// SPDX-License-Identifier: Apache-2.0
use super::{err, SourceCell, SourceRelativeValue, SourceSnapshotContext};
use meta_protocol::source::generation::{
    lease::{lease_key, progress_key},
    multipart::{key, Entry, PAGE_LEDGER},
    row_key, Binding, Cell, Record,
};
use std::io;
impl SourceSnapshotContext<'_, '_> {
    fn check_multipart(
        &mut self,
        revision: u64,
        b: &Binding,
        position: u16,
        entry: &Entry,
    ) -> io::Result<()> {
        use meta_protocol::source::generation::evidence::evidence_key;
        let g = self.generation;
        let key_for = |ordinal, n| key(g, b, position, ordinal, n).map_err(err);
        match entry {
            Entry::Page(ledger) => {
                let mut total = 0;
                for (ordinal, size) in &ledger.0 {
                    let SourceCell::Generation(upload) = self.source(key_for(*ordinal, 0)?)? else {
                        return Err(err("missing generation upload"));
                    };
                    total += *size;
                    if upload.binding != *b
                        || !matches!(&upload.record,Record::Multipart(p,Entry::Upload{value,reserved})
                        if *p==position && *reserved==total && value.size==*size && value.ordinal==*ordinal)
                    {
                        return Err(err("foreign multipart reservation"));
                    }
                }
            }
            Entry::Part {
                ordinal, number, ..
            } => {
                let row = self
                    .optional_record(key_for(*ordinal, 0)?)?
                    .ok_or_else(|| err("orphan part receipt"))?;
                let SourceRelativeValue::Source(SourceCell::Generation(upload)) = &row.value else {
                    return Err(err("missing generation upload"));
                };
                if row.revision < revision
                    || upload.binding != *b
                    || !matches!(&upload.record,Record::Multipart(p,Entry::Upload{value,..})
                        if *p==position && value.ordinal==*ordinal && value.parts>=*number)
                {
                    return Err(err("orphan generation part receipt"));
                }
            }
            Entry::Upload { value, reserved } => {
                let SourceCell::Generation(page) = self.source(key_for(PAGE_LEDGER, 0)?)? else {
                    return Err(err("missing upload ledger"));
                };
                if page.binding != *b
                    || !matches!(&page.record,Record::Multipart(p,Entry::Page(ledger)) if *p==position && ledger.contains(value.ordinal,value.size,*reserved))
                {
                    return Err(err("unreserved generation upload"));
                }
                let issued = self
                    .optional_record(evidence_key(g, &b.tenant, &b.job, position).map_err(err)?)?
                    .ok_or_else(|| err("orphan upload"))?;
                let SourceRelativeValue::Source(SourceCell::Generation(row)) = &issued.value else {
                    return Err(err("missing issuance"));
                };
                let Record::Evidence(proof) = &row.record else {
                    return Err(err("wrong generation proof"));
                };
                if row.binding != *b
                    || proof.position != position
                    || match &proof.completed {
                        Some((_, bytes)) => {
                            issued.revision <= revision || !value.matches_report(bytes)
                        }
                        None => issued.revision >= revision,
                    }
                {
                    return Err(err("generation upload is outside the issued page"));
                }
                let mut previous = 0;
                for n in 1..=value.parts {
                    let row = self
                        .optional_record(key_for(value.ordinal, n)?)?
                        .ok_or_else(|| err("missing generation part"))?;
                    let SourceRelativeValue::Source(SourceCell::Generation(part)) = &row.value
                    else {
                        return Err(err("invalid part receipt"));
                    };
                    if row.revision <= previous
                        || row.revision > revision
                        || part.binding != *b
                        || !matches!(&part.record,Record::Multipart(p,Entry::Part{ordinal,number,..}) if *p==position && *ordinal==value.ordinal && *number==n)
                    {
                        return Err(err("reordered generation part"));
                    }
                    previous = row.revision;
                }
            }
        }
        Ok(())
    }
    pub(super) fn check_generation(&mut self, revision: u64, row: &Cell) -> io::Result<()> {
        let b = &row.binding;
        let g = self.generation;
        if let Record::Planning(planned) = &row.record {
            let original = self
                .optional_record(planned.work.key(g).map_err(err)?)?
                .ok_or_else(|| err("missing original pre-plan append"))?;
            if original.revision >= revision
                || !matches!(&original.value,SourceRelativeValue::Source(SourceCell::GeneratedWork(work)) if **work==planned.work)
                || &planned.cell().map_err(err)? != row
                || self
                    .optional_record(row_key(g, &b.tenant, &b.job, 0).map_err(err)?)?
                    .is_some()
            {
                return Err(err(
                    "orphan or already adopted generated planning reservation",
                ));
            }
            return Ok(());
        }
        let marker = match &row.record {
            Record::Multipart(p, entry) => return self.check_multipart(revision, b, *p, entry),
            Record::Leased(l) => {
                let key = progress_key(g, &b.tenant, &b.job).map_err(err)?;
                let SourceCell::Generation(progress) = self.source(key)? else {
                    return Err(err("lease lacks progress"));
                };
                if progress.binding != *b
                    || l.fence > revision
                    || !matches!(progress.record,Record::Progress{claimed,..} if claimed>l.position)
                {
                    return Err(err("invalid generation lease"));
                }
                return Ok(());
            }
            Record::Progress { claimed, total } => Some((*claimed, *total)),
            _ => None,
        };
        let mut head = None;
        if marker.is_some()
            || matches!(
                &row.record,
                Record::Evidence(_)
                    | Record::Published(_)
                    | Record::Control(_)
                    | Record::Reported(_)
                    | Record::AppendPin(_)
                    | Record::Reader(..)
            )
        {
            let key = row_key(g, &b.tenant, &b.job, 0).map_err(err)?;
            let original = self
                .optional_record(key)?
                .ok_or_else(|| err("missing generation header"))?;
            let SourceRelativeValue::Source(SourceCell::Generation(c)) = &original.value else {
                return Err(err("wrong generation header"));
            };
            let seeded = matches!(&row.record,Record::AppendPin(pin) if pin.phase<=2 && original.revision==revision);
            if (if seeded {
                original.revision != revision
            } else {
                original.revision >= revision
            }) || c.binding != *b
            {
                return Err(err("foreign generation progress"));
            }
            head = Some((original.revision, (**c).clone()));
        }
        let (origin, check) = head
            .as_ref()
            .map(|(at, h)| (*at, h))
            .unwrap_or((revision, row));
        let bytes = crate::source::generation::verify(self.generation, origin, check, |key| {
            let record = self
                .optional_record(key)?
                .ok_or_else(|| err("missing generation peer"))?;
            if let SourceRelativeValue::Source(SourceCell::Generation(peer)) = &record.value {
                return Ok(Some((record.revision, (**peer).clone())));
            }
            Err(err("wrong generation peer"))
        })?
        .ok_or_else(|| err("incomplete generation submission"))?;
        let input = b.decode(&bytes).map_err(err)?;
        if meta_protocol::source::indexing::native::is_index(&input) {
            let row=self.optional_record(meta_protocol::source::indexing::native::Binding::key_for(g,&b.tenant,&input.artifact,&input.generation).map_err(err)?)?
                .ok_or_else(||err("orphan Native index Generation"))?;
            let SourceRelativeValue::Source(SourceCell::IndexNativeBinding(original))=&row.value else{return Err(err("wrong Native index binding"));};
            if row.revision!=origin || !original.matches(&input).map_err(err)? {return Err(err("Native index original Generation differs from its signed DDL"));}
        }
        if input
            .idempotency
            .starts_with(meta_protocol::source::generation::append::PREFIX)
        {
            use meta_protocol::source::generation::append::Pin;
            let Some(entry) = self.optional_record(Pin::key(g, &b.tenant, &b.job).map_err(err)?)?
            else {
                return Err(err("missing original generated snapshot hold"));
            };
            let SourceRelativeValue::Source(SourceCell::Generation(c)) = &entry.value else {
                return Err(err("foreign source hold"));
            };
            let Record::AppendPin(pin) = &c.record else {
                return Err(err("wrong generated source hold"));
            };
            if c.binding != *b
                || pin.origin.slot().map_err(err)? != input.idempotency
                || (pin.phase == 1 && entry.revision != origin)
                || (pin.phase == 2 && entry.revision < origin)
                || (pin.phase > 2 && entry.revision <= origin)
            {
                return Err(err(
                    "generated source hold differs from original submission",
                ));
            }
            if let Record::Reader(reverse,h)=&row.record {
                use meta_protocol::source::{generated, generation::evidence::publication_key,input::FrameTransferPhase};
                let h=&**h;
                let other=Cell{binding:b.clone(),record:Record::Reader(!reverse,Box::new(h.clone()))};
                let Some(pair)=self.optional_record(other.key(g).map_err(err)?)? else{return Err(err("missing generated reader peer"))};
                let Some(native)=self.optional_record(publication_key(g,&b.tenant,&b.job).map_err(err)?)? else{return Err(err("missing generated native publication"))};
                let Some(source)=self.optional_record(generated::key(g,&h.work).map_err(err)?)? else{return Err(err("missing generated source publication"))};
                let Record::AppendPin(pin)=&c.record else{return Err(err("invalid generated original source owner"))};
                if pair.revision!=revision || !matches!(&pair.value, SourceRelativeValue::Source(SourceCell::Generation(v)) if **v==other)
                    || h.source_publication_revision>=revision || native.revision!=h.native_publication_revision || source.revision!=h.source_publication_revision
                    || pin.phase!=2 || pin.table!=h.request.uuid || pin.snapshot!=h.request.snapshot || pin.owner!=h.generation_owner || pin.metadata!=h.source_metadata
                    || pin.origin.target!=h.request.target || !pin.origin.matches(&h.work)
                    || !matches!(&native.value,SourceRelativeValue::Source(SourceCell::Generation(v)) if v.binding==*b && matches!(&v.record,Record::Published(p) if p.manifest==h.native_manifest && p.reports==h.reports && p.at==h.native_published_at))
                    || !matches!(&source.value,SourceRelativeValue::Source(SourceCell::GeneratedPublication(v)) if v.work==h.work && v.published.is_some_and(|p|p.index==source.revision) && matches!(&v.phase,FrameTransferPhase::Verified{revision,..} if revision==&h.manifest))
                    {return Err(err("foreign generated reader/source/Native publication"))}
                return Ok(())
            }
            if matches!(&row.record, Record::AppendPin(_)) {
                return Ok(());
            }
        }
        if matches!(&row.record, Record::AppendPin(_)) {
            return Err(err("foreign hold on ordinary generation"));
        }
        use meta_protocol::source::generation::evidence::{evidence_key, Reported};
        if let Record::Reported(r) = &row.record {
            let input = b.decode(&bytes).map_err(err)?;
            if r.created != input.created
                || r.memory != input.memory
                || usize::from(r.total) != input.pages.len()
                || !input.recoverable_publication()
                || input.initial_pages().len() != input.pages.len()
            {
                return Err(err("wrong generation publication candidate"));
            }
            let mut latest = 0;
            for n in &r.positions {
                let stored = self
                    .optional_record(evidence_key(g, &b.tenant, &b.job, *n).map_err(err)?)?
                    .ok_or_else(|| err("orphan completion index"))?;
                let SourceRelativeValue::Source(SourceCell::Generation(page)) = &stored.value
                else {
                    return Err(err("wrong generation receipt"));
                };
                if page.binding != *b
                    || !matches!(&page.record,Record::Evidence(e) if e.position==*n && e.completed.is_some())
                {
                    return Err(err("foreign generation completion index"));
                }
                latest = latest.max(stored.revision);
            }
            if latest != revision {
                return Err(err("stale generation completion index"));
            }
        }
        if let Record::Control(control) = &row.record {
            if control.after.is_none()
                && self
                    .optional_record(
                        meta_protocol::source::generation::evidence::publication_key(
                            g, &b.tenant, &b.job,
                        )
                        .map_err(err)?,
                    )?
                    .is_some()
            {
                return Err(err("cancelled generation was published"));
            }
        }
        if let Record::Published(publication) = &row.record {
            use meta_protocol::source::generation::evidence::verify_reports;
            let input = b.decode(&bytes).map_err(err)?;
            if !verify_reports(&input, publication, |n| {
                let key = evidence_key(g, &b.tenant, &b.job, n).map_err(err)?;
                let record = self
                    .optional_record(key)?
                    .ok_or_else(|| err("missing published page"))?;
                if record.revision >= revision {
                    return Err(err("publication precedes page"));
                }
                let SourceRelativeValue::Source(SourceCell::Generation(c)) = &record.value else {
                    return Ok(None);
                };
                let Record::Evidence(v) = &c.record else {
                    return Ok(None);
                };
                Ok((c.binding == *b).then(|| (**v).clone()))
            })? {
                return Err(err("broken published generation"));
            }
        }
        if let Record::Evidence(proof) = &row.record {
            let input = b.decode(&bytes).map_err(err)?;
            let key = lease_key(g, &b.tenant, &b.job, proof.position).map_err(err)?;
            let SourceCell::Generation(c) = self.source(key)? else {
                return Err(err("orphan generation receipt"));
            };
            let Record::Leased(l) = c.record else {
                return Err(err("generation receipt lacks lease"));
            };
            if c.binding != *b || l.fence >= revision {
                return Err(err("generation receipt precedes lease"));
            }
            proof.verify(&l, &input).map_err(err)?;
            if proof.completed.is_some()
                && input.recoverable_publication()
                && input.pages.len() == input.initial_pages().len()
            {
                let SourceCell::Generation(index) =
                    self.source(Reported::key(g, b, input.created).map_err(err)?)?
                else {
                    return Err(err("missing completion index"));
                };
                if index.binding != *b
                    || !matches!(&index.record,Record::Reported(r) if r.positions.contains(&proof.position))
                {
                    return Err(err("completion is absent from its index"));
                }
            }
        }
        if let Some((claimed, total)) = marker {
            let input = b.decode(&bytes).map_err(err)?;
            let pages = input.initial_pages();
            if pages.len() != usize::from(total) {
                return Err(err("invalid claimed page count"));
            }
            let mut previous = origin;
            for (n, page) in pages.iter().take(usize::from(claimed)).enumerate() {
                let key = lease_key(g, &b.tenant, &b.job, n as u16).map_err(err)?;
                let SourceCell::Generation(c) = self.source(key)? else {
                    return Err(err("missing page lease"));
                };
                let Record::Leased(l) = c.record else {
                    return Err(err("wrong lease record"));
                };
                if c.binding != *b
                    || l.position as usize != n
                    || l.id != page.id
                    || l.fence <= previous
                {
                    return Err(err("foreign or reordered generation lease"));
                }
                previous = l.fence;
            }
            if previous != revision {
                let key = meta_protocol::source::generation::control::key(g, &b.tenant, &b.job)
                    .map_err(err)?;
                let marker = self
                    .optional_record(key)?
                    .ok_or_else(|| err("progress lacks return decision"))?;
                if let SourceRelativeValue::Source(SourceCell::Generation(state)) = &marker.value {
                    if previous < revision
                        && marker.revision >= revision
                        && state.binding == *b
                        && matches!(&state.record,Record::Control(control) if control.returned==revision)
                    {
                        return Ok(());
                    }
                }

                return Err(err("progress does not match last issued lease"));
            }
        }
        Ok(())
    }
}
