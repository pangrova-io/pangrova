// SPDX-License-Identifier: Apache-2.0
//! DROP unbinds an exact name. Historical task evidence remains tied to the
//! original declaration and physical root even when that name has been reused.
use super::*;
use meta_protocol::source::lance::{
    binding::{self, Current},
    declaration_key,
    namespace::Name,
    retention::Coverage,
    Slot,
};

impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_lance_head(&mut self, h: &source::SourceHead, at: u64) -> io::Result<()> {
        self.catalog_revision(&h.source)?;
        if let Some(root) = &h.ordinary {
            let key =
                meta_protocol::source::ordinary::publication_key(self.generation, &root.execution)
                    .map_err(err)?;
            let matches = match self.optional_related(key)? {
                Some(SourceRelativeValue::Source(SourceCell::LancePublication(row))) => {
                    row.source == h.source
                        && row.root().map_err(err)? == **root
                        && row.original.version + 1 == h.version
                        && row.original.rows == h.rows
                        && row.original.query.expected_head_revision.checked_add(1)
                            == Some(h.head_revision)
                }
                None => {
                    self.native_projection(
                        h.source.table_uuid().map_err(err)?,
                        &root.execution,
                        at,
                    )?
                    .1 == *h
                }
                _ => false,
            };
            if !matches {
                return Err(err("Lance publication differs from selected head"));
            }
        }
        if let Some(root) = &h.accepted {
            let SourceCell::Reservation(r) = self.source(
                source::original_reservation_key(self.generation, &root.membership_id)
                    .map_err(err)?,
            )?
            else {
                return Err(err("source head missing original accepted reservation"));
            };
            if r.state != WriteState::Accepted
                || !same_source(&r.source, &h.source)
                || &r.candidate != root
            {
                return Err(err("source head differs from original accepted root"));
            }
        }
        Ok(())
    }

    /// Snapshot checks use the declaration at its original UUID, never a new
    /// table under the same name. The initial grant must precede retirement.
    pub(super) fn historical_declaration(
        &mut self,
        table: [u8; 16],
        at: u64,
    ) -> io::Result<(u64, meta_protocol::source::lance::Declaration)> {
        let (revision, slot) = self.lance_slot(table)?;
        match *slot {
            Slot::Document(d) if revision <= at => Ok((revision, d)),
            Slot::RetiredPublished {
                original, created, ..
            } if created <= at && at < revision => Ok((created, original)),
            _ => Err(err("Lance grant outside the original declaration lifetime")),
        }
    }

    fn lance_slot(&mut self, table: [u8; 16]) -> io::Result<(u64, Box<Slot>)> {
        let key = declaration_key(self.generation, table).map_err(err)?;
        let record = self
            .optional_record(key)?
            .ok_or_else(|| err("missing original Lance declaration"))?;
        let SourceRelativeValue::Source(SourceCell::LanceDeclaration(slot)) = record.value else {
            return Err(err("invalid original Lance declaration"));
        };
        Ok((record.revision, slot))
    }

    /// Validate the publication against the binding active at its original
    /// SQL acceptance. A late custody ACK cannot retroactively publish a row.
    pub(super) fn check_publication_binding(
        &mut self,
        row: &meta_protocol::source::ordinary::PublicationState,
        at: u64,
    ) -> io::Result<()> {
        let Some(bound_at) = row.name_revision else {
            return Ok(());
        };
        let source = row.logical_source();
        let name = binding::Name {
            uuid: source.table_uuid().map_err(err)?,
            table: source.table,
            incarnation: source.deployment_incarnation,
        };
        let key = binding::previous_key(self.generation, name.uuid, bound_at).map_err(err)?;
        let last = self.optional_record(key)?;
        let closed_at = last.as_ref().map(|v| v.revision);
        if let Some(closed) = last {
            if bound_at >= closed.revision
                || row.published && at >= closed.revision
                || !matches!(closed.value,SourceRelativeValue::Source(SourceCell::LanceDeclaration(slot))
                    if matches!(slot.as_ref(), Slot::PreviousName {name: n, bound_at: since}
                        if **n == name && *since == bound_at))
            {
                return Err(err("Lance publication outside original name interval"));
            }
        } else {
            let Some(current) = self.optional_record(name.key(self.generation).map_err(err)?)?
            else {
                return Err(err("missing Lance publication binding"));
            };
            if current.revision != bound_at
                || !matches!(current.value,
                SourceRelativeValue::Source(SourceCell::LanceDeclaration(slot))
                    if matches!(slot.as_ref(), Slot::Name(n) if **n == name))
            {
                return Err(err("changed Lance publication binding"));
            }
        }
        let query = &row.original.query;
        let key = meta_protocol::source::query::admission_key(
            self.generation,
            query.owner.execution_id.as_bytes(),
        )
        .map_err(err)?;
        let (accepted, grant) =
            meta_protocol::source::query::OriginalQueryAdmission::decode(&self.raw(&key)?)
                .map_err(err)?;
        if accepted <= bound_at
            || accepted >= at
            || closed_at.is_some_and(|end| accepted >= end)
            || grant.owner.tenant != name.table.tenant
            || grant.owner.principal != query.scope.principal
        {
            return Err(err("Lance publication admission predates its name"));
        }
        Ok(())
    }

    pub(super) fn current_binding(&mut self, src: &SourceIdentity) -> io::Result<Option<Current>> {
        let key =
            binding::current_key(self.generation, src.table_uuid().map_err(err)?).map_err(err)?;
        let Some(reverse) = self.optional_record(key)? else {
            return Ok(None);
        };
        let SourceRelativeValue::Source(SourceCell::LanceDeclaration(row)) = reverse.value else {
            return Err(err("foreign Lance name reverse"));
        };
        if matches!(row.as_ref(), Slot::RetiredName { .. }) {
            return Ok(None);
        }
        let Slot::Bound(current) = *row else {
            return Err(err("invalid reverse Lance slot"));
        };
        let Some(name) = self.optional_record(current.name.key(self.generation).map_err(err)?)?
        else {
            return Err(err("missing bound Lance name"));
        };
        if current.head.source != *src
            || current.published == name.revision
            || name.revision.max(current.published) != reverse.revision
            || !matches!(name.value,SourceRelativeValue::Source(SourceCell::LanceDeclaration(slot))
                if matches!(slot.as_ref(), Slot::Name(n) if n.as_ref()==&current.name))
        {
            return Err(err("detached Lance name or foreign reverse"));
        }
        Ok(Some(*current))
    }

    fn named_head(&mut self, src: &SourceIdentity) -> io::Result<SourceCell> {
        if let Some(current) = self.current_binding(src)? {
            return Ok(SourceCell::Head(current.head));
        }
        self.source(source::source_head_key(self.generation, src).map_err(err)?)
    }

    fn require_vacated(
        &mut self,
        name: &meta_protocol::source::acl::TableIdentity,
        before: u64,
    ) -> io::Result<()> {
        let key = binding::vacated_key(self.generation, name).map_err(err)?;
        let Some(row) = self.optional_record(key)? else {
            return Err(err("missing vacated Lance name"));
        };
        if row.revision > before
            || !matches!(row.value,
            SourceRelativeValue::Source(SourceCell::LanceDeclaration(slot))
                if matches!(slot.as_ref(),Slot::Vacated(v) if v.table == *name))
        {
            return Err(err("vacated Lance name differs from its original scope"));
        }
        Ok(())
    }

    pub(super) fn check_lance_declaration(&mut self, slot: &Slot, revision: u64) -> io::Result<()> {
        let d = match slot {
            Slot::Vacated(name) => {
                let (at, slot) = self.lance_slot(name.uuid)?;
                let d = match slot.as_ref() {
                    Slot::Document(d) if at < revision => {
                        let Some(_) = self.current_binding(&d.source)? else {
                            return Err(err("vacated Lance source was never moved"));
                        };
                        d
                    }
                    Slot::RetiredPublished {
                        original, created, ..
                    }
                    | Slot::RetiredEmpty { original, created }
                        if *created < revision && revision <= at =>
                    {
                        original
                    }
                    _ => return Err(err("vacated Lance name has no original owner")),
                };
                if name.table.schema != d.source.table.schema
                    || name.table.tenant != d.source.table.tenant
                    || name.table.catalog != d.source.table.catalog
                    || name.incarnation != d.source.deployment_incarnation
                {
                    return Err(err("vacated Lance name crossed ownership"));
                }
                return Ok(());
            }
            Slot::PreviousName { name, bound_at } => {
                self.require_vacated(&name.table, revision)?;
                let (at, slot) = self.lance_slot(name.uuid)?;
                let (d, created) = match slot.as_ref() {
                    Slot::Document(d) => (d, at),
                    Slot::RetiredPublished {
                        original, created, ..
                    }
                    | Slot::RetiredEmpty { original, created }
                        if revision <= at =>
                    {
                        (original, *created)
                    }
                    _ => return Err(err("previous Lance name has no declaration")),
                };
                if *bound_at <= created
                    || *bound_at >= revision
                    || d.source.table.tenant != name.table.tenant
                    || d.source.table.catalog != name.table.catalog
                    || d.source.table.schema != name.table.schema
                    || d.source.deployment_incarnation != name.incarnation
                {
                    return Err(err("invalid Lance binding interval"));
                }
                return Ok(());
            }
            Slot::RetiredName { name, bound_at } => {
                let key =
                    binding::previous_key(self.generation, name.uuid, *bound_at).map_err(err)?;
                let Some(last) = self.optional_record(key)? else {
                    return Err(err("missing last Lance binding"));
                };
                if last.revision != revision
                    || !matches!(last.value,
                    SourceRelativeValue::Source(SourceCell::LanceDeclaration(slot))
                        if matches!(slot.as_ref(),Slot::PreviousName {name: v, bound_at: at} if v == name && at == bound_at))
                {
                    return Err(err("retired Lance name does not match its interval"));
                }
                self.require_vacated(&name.table, revision)?;
                let (dropped, slot) = self.lance_slot(name.uuid)?;
                let (original, created) = match *slot {
                    Slot::RetiredEmpty { original, created }
                    | Slot::RetiredPublished {
                        original, created, ..
                    } => (original, created),
                    _ => return Err(err("retired Lance name without immutable retirement")),
                };
                let src = original.source;
                if dropped != revision
                    || *bound_at >= dropped
                    || *bound_at <= created
                    || name.table.tenant != src.table.tenant
                    || name.table.catalog != src.table.catalog
                    || name.table.schema != src.table.schema
                    || name.incarnation != src.deployment_incarnation
                {
                    return Err(err(
                        "retired Lance name does not belong to its original table",
                    ));
                }
                return Ok(());
            }
            Slot::Name(name) => {
                let key = binding::current_key(self.generation, name.uuid).map_err(err)?;
                let Some(reverse) = self.optional_record(key)? else {
                    return Err(err("missing Lance reverse"));
                };
                if !matches!(reverse.value, SourceRelativeValue::Source(SourceCell::LanceDeclaration(row))
                        if matches!(row.as_ref(),Slot::Bound(c) if c.name == **name
                            && c.published != revision && reverse.revision == revision.max(c.published)))
                {
                    return Err(err("Lance name bound to foreign source"));
                }
                return Ok(());
            }
            Slot::Bound(current) => {
                self.require_vacated(&current.head.source.table, revision)?;
                let (created, declaration) = self.lance_slot(current.name.uuid)?;
                if !matches!(declaration.as_ref(),Slot::Document(d)
                        if !d.event_table() && d.source == current.head.source && d.schema_sha256 == current.head.schema_sha256
                            && (current.head.version > 0 || d.initial() == current.head))
                    || (created == current.published) != (current.head.version == 0)
                    || current.published < created
                    || current.published > revision
                    || self.current_binding(&current.head.source)?.as_ref()
                        != Some(current.as_ref())
                {
                    return Err(err(
                        "Lance name missing original publication or declaration",
                    ));
                }
                return self.check_lance_head(&current.head, current.published);
            }
            Slot::Physical(s) => {
                let (at, original) = self.lance_slot(s.table_uuid().map_err(err)?)?;
                if !(at == revision
                    && matches!(original.as_ref(),
                    Slot::Document(d) | Slot::RetiredEmpty { original: d, .. } if d.source == *s))
                    && !matches!(original.as_ref(), Slot::RetiredPublished { original: d, created, .. }
                        if d.source == *s && *created == revision)
                {
                    return Err(err("orphan Lance physical root"));
                }
                return Ok(());
            }
            Slot::Document(d) => {
                let s = &d.source;
                let head = self.named_head(s)?;
                let matches = match head {
                    SourceCell::Head(h) => h.source == *s && h.schema_sha256 == d.schema_sha256,
                    SourceCell::EventHead(h) => {
                        h.source == *s && h.schema == d.schema_sha256 && d.event_table()
                    }
                    _ => false,
                };
                let ns = Name::for_source(s);
                if !matches
                    || !matches!(self.source(ns.key(self.generation).map_err(err)?)?,
                    SourceCell::LanceNamespace(row) if row.live && row.name == ns && row.generation <= revision)
                {
                    return Err(err(
                        "Lance declaration lost its original schema or live namespace",
                    ));
                }
                d
            }
            Slot::RetiredEmpty { original, created }
            | Slot::RetiredPublished {
                original, created, ..
            } => {
                let s = &original.source;
                if *created >= revision || s.generation != 1 || original.event_table() {
                    return Err(err("invalid Lance retirement"));
                }
                if let Slot::RetiredPublished {
                    published, head, ..
                } = slot
                {
                    if *published <= *created
                        || *published >= revision
                        || head.source != *s
                        || head.schema_sha256 != original.schema_sha256
                    {
                        return Err(err("invalid Lance retired head chronology"));
                    }
                    self.check_lance_head(head, *published)?;
                    let uuid = s.table_uuid().map_err(err)?;
                    let key = if head.ordinary.is_some() {
                        meta_protocol::source::ordinary::version_key(
                            self.generation,
                            uuid,
                            head.version,
                        )
                    } else {
                        meta_protocol::source::lance::retention::Origin::key_for(
                            self.generation,
                            uuid,
                            head.version,
                        )
                    }
                    .map_err(err)?;
                    let row = self
                        .optional_record(key)?
                        .ok_or_else(|| err("missing retired Lance version"))?;
                    let exact = match row.value {
                        SourceRelativeValue::Source(SourceCell::LanceVersion(v)) => head
                            .ordinary
                            .as_ref()
                            .is_some_and(|r| v.execution == r.execution),
                        SourceRelativeValue::Source(SourceCell::BlobRetentionOrigin(o)) => head
                            .accepted
                            .as_ref()
                            .is_some_and(|r| o.fingerprint == r.membership_id),
                        _ => false,
                    };
                    if !exact || row.revision != *published {
                        return Err(err(
                            "retired Lance version differs from original publication",
                        ));
                    }
                }
                self.catalog_revision(s)?;
                self.require_vacated(&s.table, revision)?;
                let key = binding::current_key(self.generation, s.table_uuid().map_err(err)?)
                    .map_err(err)?;
                let name = match self.optional_record(key)? {
                    None => source::source_head_key(self.generation, s).map_err(err)?,
                    Some(row) => {
                        let SourceRelativeValue::Source(SourceCell::LanceDeclaration(reverse)) =
                            row.value
                        else {
                            return Err(err("foreign retired Lance binding"));
                        };
                        let Slot::RetiredName { name, .. } = *reverse else {
                            return Err(err("retired Lance table retains a live binding"));
                        };
                        if row.revision != revision {
                            return Err(err("different retirement revisions"));
                        }
                        name.key(self.generation).map_err(err)?
                    }
                };
                if let Some(row) = self.optional_record(name)? {
                    let SourceRelativeValue::Source(cell) = row.value else {
                        return Err(err("foreign replacement for retired Lance name"));
                    };
                    if row.revision <= revision
                        || cell.lance_identity().is_some_and(|new| {
                            new.table_id == s.table_id || new.dataset_uri == s.dataset_uri
                        })
                    {
                        return Err(err("retired Lance identity was rebound"));
                    }
                }
                original
            }
        };
        let root = Slot::Physical(d.source.clone());
        if self.source(root.key(self.generation).map_err(err)?)?
            != SourceCell::LanceDeclaration(Box::new(root))
        {
            return Err(err("Lance declaration lost its physical root"));
        }
        let key =
            Coverage::key_for(self.generation, d.source.table_uuid().map_err(err)?).map_err(err)?;
        if !matches!(self.source(key)?, SourceCell::BlobRetentionCoverage(c) if c.declaration == d.declaration_sha256)
        {
            return Err(err("Lance declaration lost its Blob coverage"));
        }
        Ok(())
    }

    pub(super) fn check_lance_coverage(&mut self, c: &Coverage, revision: u64) -> io::Result<()> {
        let (at, slot) = self.lance_slot(c.table)?;
        let v = match slot.as_ref() {
            Slot::RetiredEmpty { original, created } => {
                if at != revision
                    || *created >= at
                    || *c != Coverage::at_creation(original, *created).map_err(err)?
                {
                    return Err(err(
                        "retired Lance coverage is not the original empty inventory",
                    ));
                }
                return Ok(());
            }
            Slot::RetiredPublished {
                original,
                created,
                published,
                head,
            } => {
                if *created != c.declared_revision
                    || c.declaration != original.declaration_sha256
                    || original.source.table_uuid() != Ok(c.table)
                    || c.allocated != c.accepted
                    || if head.accepted.is_some() {
                        c.accepted != head.version || revision != *published
                    } else {
                        c.accepted != 0 || revision != *created
                    }
                {
                    return Err(err(
                        "retired Lance coverage differs from original publication",
                    ));
                }
                return Ok(());
            }
            Slot::Document(d) => d,
            Slot::PreviousName { .. }
            | Slot::Physical(_)
            | Slot::Name(_)
            | Slot::Bound(_)
            | Slot::Vacated(_)
            | Slot::RetiredName { .. } => {
                return Err(err("foreign original Blob coverage declaration"))
            }
        };
        let matches_source = match self.named_head(&v.source)? {
            SourceCell::Head(h) => {
                h.source == v.source
                    && (h.accepted.is_none() || c.accepted == h.version)
                    && (h.version != 0 || c.accepted == 0)
                    && (!v.event_table() || h == v.initial() && c.allocated == 0)
            }
            SourceCell::EventHead(h) => {
                h.source == v.source
                    && h.schema == v.schema_sha256
                    && v.event_table()
                    && c.allocated == 0
                    && c.accepted == 0
            }
            _ => false,
        };
        if at != c.declared_revision
            || v.declaration_sha256 != c.declaration
            || v.source.table_uuid() != Ok(c.table)
            || !matches_source
        {
            return Err(err(
                "Blob coverage differs from the original declaration or accepted head",
            ));
        }
        Ok(())
    }

    /// Snapshot evidence only. No live lookup may grant access through a retired slot.
    pub(super) fn lance_history_head(
        &mut self,
        source: &SourceIdentity,
        at: u64,
    ) -> io::Result<source::SourceHead> {
        self.lance_history(source, at, None)
    }

    /// Quality rule creation and retirement are synchronous authority decisions.
    /// Unlike an external ACK neither can be accepted after the name was dropped.
    pub(super) fn lance_rule_head(
        &mut self,
        source: &SourceIdentity,
        rule_id: u64,
        at: u64,
    ) -> io::Result<source::SourceHead> {
        self.lance_history(source, at, Some(rule_id))
    }

    fn lance_history(
        &mut self,
        source: &SourceIdentity,
        at: u64,
        rule_id: Option<u64>,
    ) -> io::Result<source::SourceHead> {
        if let Some(current) = self.current_binding(source)? {
            return Ok(current.head);
        }
        let name = source::source_head_key(self.generation, source).map_err(err)?;
        if let Some(SourceRelativeValue::Source(SourceCell::Head(head))) =
            self.optional_related(name)?
        {
            if same_source(&head.source, source) {
                return Ok(head);
            }
        }
        let (dropped, slot) = self.lance_slot(source.table_uuid().map_err(err)?)?;
        retired_head(slot.as_ref(), dropped, source, at, rule_id)
    }
}

fn retired_head(
    slot: &Slot,
    dropped: u64,
    source: &SourceIdentity,
    at: u64,
    rule_id: Option<u64>,
) -> io::Result<source::SourceHead> {
    let (original, created, head) = match slot {
        Slot::RetiredEmpty { original, created } => (original, created, original.initial()),
        Slot::RetiredPublished {
            original,
            created,
            head,
            ..
        } => (original, created, (**head).clone()),
        _ => return Err(err("history lacks a matching Lance source")),
    };
    // Terminal evidence can arrive after DROP. The immutable execution must
    // still refer to the exact old identity and cannot bind to a new table.
    if original.source != *source
        || at < *created
        || rule_id.is_some_and(|id| id <= *created || id > at || at >= dropped)
        || *created >= dropped
        || original.event_table()
    {
        return Err(err("history differs from retired Lance identity"));
    }
    Ok(head)
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::source::{acl::TableIdentity, lance::Declaration};

    #[test]
    fn quality_rules_must_belong_to_the_original_live_interval() {
        let id = "01010101-0101-0101-0101-010101010101";
        let mut source = SourceIdentity {
            table: TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "raw".into(),
                table: "items".into(),
            },
            table_id: id.into(),
            dataset_uri: format!("s3://bucket/{id}.lance"),
            generation: 1,
            deployment_incarnation: "incarnation".into(),
            deployment_revision: 2,
            exact_storage_scope_sha256: [3; 32],
        };
        let original = Declaration {
            source: source.clone(),
            schema_sha256: [4; 32],
            declaration_sha256: meta_common::digest::sha256(b"original"),
            document: b"original".to_vec(),
        };
        let head = original.initial();
        let slot = Slot::RetiredEmpty {
            original,
            created: 9,
        };
        assert_eq!(
            retired_head(&slot, 14, &source, 11, Some(11)).unwrap(),
            head
        );
        assert_eq!(
            retired_head(&slot, 14, &source, 13, Some(11)).unwrap(),
            head
        );
        for (created, at) in [(9, 11), (13, 12), (11, 14), (15, 15)] {
            assert!(retired_head(&slot, 14, &source, at, Some(created)).is_err());
        }
        assert_eq!(retired_head(&slot, 14, &source, 15, None).unwrap(), head);
        source.table_id = "02020202-0202-0202-0202-020202020202".into();
        source.dataset_uri = format!("s3://bucket/{}.lance", source.table_id);
        assert!(retired_head(&slot, 14, &source, 11, Some(11)).is_err());
        assert!(retired_head(&slot, 14, &source, 15, None).is_err());
    }
}
