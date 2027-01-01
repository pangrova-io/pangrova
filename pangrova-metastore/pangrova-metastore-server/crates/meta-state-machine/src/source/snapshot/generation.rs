// SPDX-License-Identifier: Apache-2.0
use super::{err, SourceCell, SourceRelativeValue, SourceSnapshotContext};
use meta_protocol::source::generation::{
    lease::{lease_key, progress_key},
    multipart::{key, Entry, PAGE_LEDGER},
    row_key, Binding, Cell, Record,
};
use std::io;
impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_dataset_release(&mut self,row:&meta_protocol::source::training::Row)->io::Result<()>{
        use meta_protocol::{state::{authoritative_anchor_key,AnchorState},source::generation::{control,execution_digest,
            evidence::{evidence_key,publication_key}}};
        use std::fmt::Write;
        let g=self.generation;let tenant=&row.id.tenant;let job=&row.control.job;
        let mut execution=String::from("artifact:");for b in execution_digest(tenant,job){write!(&mut execution,"{b:02x}").map_err(err)?;}
        let (ar,anchor)=AnchorState::decode(&self.raw(&authoritative_anchor_key(g,&execution).map_err(err)?)?).map_err(err)?;
        let current=self.optional_record(row.id.key(g).map_err(err)?)?.ok_or_else(||err("missing releasing Dataset"))?;
        if ar>=current.revision || !anchor.retired || anchor.anchor.execution_id!=execution || row.control.stage<5 {
            return Err(err("Dataset source release preceded original execution retirement"));
        }
        let header=self.optional_record(row_key(g,tenant,job,0).map_err(err)?)?.ok_or_else(||err("missing release original export"))?;
        let SourceRelativeValue::Source(SourceCell::Generation(h))=&header.value else{return Err(err("wrong Dataset release original"));};
        let bytes=crate::source::generation::verify(g,header.revision,h,|k| {
            let Some(v)=self.optional_record(k)? else{return Ok(None)};
            match v.value{SourceRelativeValue::Source(SourceCell::Generation(c))=>Ok(Some((v.revision,*c))),_=>Err(err("wrong export record"))}
        })?.ok_or_else(||err("missing original Dataset export chunks"))?;
        let b=&h.binding;let input=b.decode(&bytes).map_err(err)?;
        if input.tenant!=*tenant || input.job!=*job || input.principal!=row.principal || input.execution_kind!="EXPORT" {
            return Err(err("Dataset release differs from original export owner"));
        }
        if let Some(p)=self.optional_record(publication_key(g,tenant,job).map_err(err)?)?{
            if p.revision>=current.revision || !matches!(&p.value,SourceRelativeValue::Source(SourceCell::Generation(c))
                if c.binding==*b && matches!(c.record,Record::Published(_))){return Err(err("foreign export publication at release"));}
            return Ok(()); // check_generation separately verifies all original published receipts.
        }
        let end=self.optional_record(control::key(g,tenant,job).map_err(err)?)?.ok_or_else(||err("missing export drain decision"))?;
        let SourceRelativeValue::Source(SourceCell::Generation(c))=&end.value else{return Err(err("foreign terminal export"));};
        let Record::Control(state)=&c.record else{return Err(err("missing export scheduling decision"));};
        if c.binding!=*b || state.after.is_some() || end.revision>=current.revision || state.failure.is_some() && row.control.stage==6 {
            return Err(err("invalid release of a nonterminal export"));
        }
        let mut count=0;
        for rank in 0..u16::try_from(input.initial_pages().len()).map_err(err)? {
            if let Some(e)=self.optional_record(evidence_key(g,tenant,job,rank).map_err(err)?)?{
                if e.revision>=current.revision || !matches!(&e.value,SourceRelativeValue::Source(SourceCell::Generation(c))
                    if c.binding==*b && matches!(&c.record,Record::Evidence(v) if v.position==rank && v.completed.is_some())){
                    return Err(err("Dataset released while an issued task is unaccounted for"));
                }
                count+=1;
            }
        }
        if state.failure.as_ref().is_some_and(|f|f.reported!=count){return Err(err("failed Dataset original report count changed"));}
        Ok(())
    }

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
                    | Record::NativeIndexReader(..)
                    | Record::Reader(..)
                    | Record::Dataset(..)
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
        if let Record::NativeIndexReader(reverse,h)=&row.record {
            use meta_protocol::{journal::{acceptance::{query_acceptance_key,QueryJournalRecord},provider::MAX_JOURNAL_EVENT_BYTES},
                state::{authoritative_anchor_key,AnchorState},source::{query::{OriginalQueryAdmission,admission_key},generation::evidence::publication_key,indexing::native::Binding as Issued}};
            let r=&h.request; let o=&r.owner;
            let pair=Cell{binding:b.clone(),record:Record::NativeIndexReader(!reverse,h.clone())};
            let p=self.optional_record(pair.key(g).map_err(err)?)?.ok_or_else(||err("missing Native index reader peer"))?;
            let n=self.optional_record(publication_key(g,&b.tenant,&b.job).map_err(err)?)?.ok_or_else(||err("missing Native index reader publication"))?;
            let i=self.optional_record(Issued::key_for(g,&b.tenant,&input.artifact,&input.generation).map_err(err)?)?
                .ok_or_else(||err("missing Native index reader issuance"))?;
            let SourceRelativeValue::Source(SourceCell::IndexNativeBinding(index))=&i.value else{return Err(err("invalid held Native index issuance"));};
            if p.revision!=revision || origin!=h.issued || i.revision!=h.issued || n.revision!=h.published || n.revision>=revision
                || !matches!(&p.value,SourceRelativeValue::Source(SourceCell::Generation(c)) if **c==pair)
                || !matches!(&n.value,SourceRelativeValue::Source(SourceCell::Generation(c)) if c.binding==*b && matches!(&c.record,Record::Published(v)
                    if v.manifest==h.native_manifest && v.reports==h.reports && v.at==h.at))
                || b.tenant!=r.subject.tenant || !index.matches(&input).map_err(err)? || index.declaration.target!=r.table
                || index.declaration.index_id!=r.index || index.declaration.generation!=r.generation || index.roster!=r.roster
                || index.declaration.catalog_revision!=r.catalog_revision || index.protected_until<h.at
                || !index.declaration.definition.as_ref().is_some_and(|d|d.kind==(if r.text_reader {2}else{11}) && input.artifact_type==(if r.text_reader {"TEXT_INDEX"}else{"VECTOR_INDEX"}) && d.snapshot==r.snapshot && d.columns.as_slice()==[r.column.as_str()]) {
                return Err(err("foreign Native index source/publication pair"));
            }
            if !r.text_reader {
                use meta_protocol::source::generation::native_reader::generated;
                if !generated::physical(&input) {
                    let (request, manifest) = generated::retained(r, &input)
                        .ok_or_else(|| err("invalid generated index dependencies"))?;
                    let peer = self.optional_record(request.key(g).map_err(err)?)?
                        .ok_or_else(|| err("generated index lacks its input reader"))?;
                    if peer.revision > revision
                        || !matches!(&peer.value, SourceRelativeValue::Source(SourceCell::Generation(c))
                            if matches!(&c.record, Record::Reader(false, held)
                                if held.request == request && held.native_manifest == manifest
                                && held.work.head_revision == r.snapshot.head_revision
                                && held.source_publication_revision < h.issued))
                    {
                        return Err(err("generated index reader and input are not one publication cut"));
                    }
                }
            }
            let (ar,a)=AnchorState::decode(&self.raw(&authoritative_anchor_key(g,&o.execution_id).map_err(err)?)?).map_err(err)?;
            let (_,accepted)=QueryJournalRecord::decode(&self.raw(&query_acceptance_key(g,&o.execution_id).map_err(err)?)?,MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
            accepted.require_at(self.applied_log).map_err(err)?;
            let (_,admission)=OriginalQueryAdmission::decode(&self.raw(&admission_key(g,o.execution_id.as_bytes()).map_err(err)?)?).map_err(err)?;
            let source=accepted.accepted().ok_or_else(||err("Native index reader lacks SQL acceptance"))?;
            if ar>self.applied || a.retired || a.query_tenant.as_deref()!=Some(r.subject.tenant.as_str()) || a.anchor.execution_id!=o.execution_id
                || a.anchor.owner_id!=o.owner_id || a.anchor.owner_incarnation!=o.owner_incarnation || a.anchor.fencing_token!=o.fence
                || source.original_owner!=*o || source.subject!=r.subject || source.accepted.acceptance_sha256!=r.acceptance
                || admission.raw_request_fingerprint!=r.fingerprint() || admission.origin.maintenance_term().is_some()
                || accepted.require_original_admission(&admission).is_err(){return Err(err("foreign Native index reader owner"));}
            return Ok(());
        }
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
            if let Record::Dataset(reverse,h)=&row.record {
                use meta_protocol::source::{generated,generation::evidence::publication_key,input::FrameTransferPhase,training::{Cell as TrainingCell,IcebergOriginal}};
                let h=&**h;
                let p=&h.publication;
                let pair=Cell{binding:b.clone(),record:Record::Dataset(!reverse,Box::new(h.clone()))};
                let other=self.optional_record(pair.key(g).map_err(err)?)?.ok_or_else(||err("missing Dataset generation peer"))?;
                if other.revision!=revision || !matches!(&other.value,SourceRelativeValue::Source(SourceCell::Generation(v)) if **v==pair){return Err(err("foreign Dataset generation peer"));}
                let dataset=self.optional_record(h.dataset.key(g).map_err(err)?)?.ok_or_else(||err("missing Dataset generation owner"))?;
                let SourceRelativeValue::Source(SourceCell::TrainingDataset(v))=&dataset.value else{return Err(err("wrong Dataset generation owner"));};
                let TrainingCell::Version(v)=v.as_ref() else{return Err(err("wrong Dataset generation primary"));};
                let owned=v.holds.iter().find(|s|s.source==h.source && s.identity==h.source_hold && s.phase==3)
                    .and_then(|s|s.iceberg.as_ref()).ok_or_else(||err("Dataset generation source not held"))?;
                if v.control.stage>=6 || dataset.revision<revision || v.id!=h.dataset || v.intent.is_empty()
                    || meta_common::digest::sha256(&v.intent)!=h.intent || !owned.targets.contains(&h.target)
                    || pin.snapshot!=owned.snapshot || pin.table!=owned.table || pin.owner!=p.owner || pin.metadata!=p.metadata
                    || pin.phase!=2 || pin.origin.target!=h.target || !pin.origin.matches(&p.work) {
                    return Err(err("Dataset generation differs from original source hold"));
                }
                let captured=self.optional_record(IcebergOriginal::key_for(g,&h.dataset,&h.source).map_err(err)?)?
                    .ok_or_else(||err("missing original Dataset source capture"))?;
                if captured.revision>=revision || !matches!(&captured.value,SourceRelativeValue::Source(SourceCell::TrainingDataset(v))
                    if matches!(v.as_ref(),TrainingCell::IcebergOriginal(o) if o.dataset==h.dataset && o.source==h.source && o.hold==h.source_hold
                        && o.work==p.work && o.metadata==p.metadata)){return Err(err("foreign original Dataset source capture"));}
                let native=self.optional_record(publication_key(g,&b.tenant,&b.job).map_err(err)?)?.ok_or_else(||err("missing Dataset Native publication"))?;
                let source=self.optional_record(generated::key(g,&p.work).map_err(err)?)?.ok_or_else(||err("missing Dataset source publication"))?;
                if p.source_at>=revision || native.revision!=p.native_at || source.revision!=p.source_at
                    || !matches!(&native.value,SourceRelativeValue::Source(SourceCell::Generation(v)) if v.binding==*b && matches!(&v.record,Record::Published(n) if n.manifest==p.native && n.reports==p.reports && n.at==p.at))
                    || !matches!(&source.value,SourceRelativeValue::Source(SourceCell::GeneratedPublication(v)) if v.work==p.work
                        && v.published.is_some_and(|at|at.index==source.revision) && matches!(&v.phase,FrameTransferPhase::Verified{revision,..} if revision==&p.object)){
                    return Err(err("foreign Dataset generation publication"));
                }
                return Ok(());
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
        if matches!(&row.record, Record::AppendPin(_) | Record::Reader(..) | Record::Dataset(..)) {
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
                if r.last_position == Some(*n) && stored.revision != revision {
                    return Err(err("latest report rank does not match the committed receipt"));
                }
                latest = latest.max(stored.revision);
            }
            if latest != revision {
                return Err(err("stale generation completion index"));
            }
        }
        if let Record::Control(control) = &row.record {
            if let Some(f)=&control.failure {
                let input=b.decode(&bytes).map_err(err)?;
                use meta_protocol::source::training::{Cell as TrainingCell,Selection};
                let reverse=self.optional_record(Selection::Job(b.tenant.clone(),b.job.clone()).key(g).map_err(err)?)?
                    .ok_or_else(||err("failed export missing original Dataset job"))?;
                let SourceRelativeValue::Source(SourceCell::TrainingDataset(ix))=&reverse.value else{return Err(err("invalid failed Dataset index"));};
                let TrainingCell::Job(id,job)=ix.as_ref() else{return Err(err("invalid failed Dataset job identity"));};
                let primary=self.optional_record(id.key(g).map_err(err)?)?.ok_or_else(||err("missing failed Dataset owner"))?;
                if id.tenant!=b.tenant || job!=&b.job || primary.revision!=reverse.revision
                    || !matches!(&primary.value,SourceRelativeValue::Source(SourceCell::TrainingDataset(c))
                        if matches!(c.as_ref(),TrainingCell::Version(row) if row.id==*id && row.control.job==*job
                            && row.principal==input.principal && !row.intent.is_empty() && row.control.stage>=2)) {
                    return Err(err("failed export differs from Dataset owner"));
                }
                let leased=self.optional_record(lease_key(g,&b.tenant,&b.job,f.position).map_err(err)?)?
                    .ok_or_else(||err("failed page missing original lease"))?;
                let current=self.optional_record(progress_key(g,&b.tenant,&b.job).map_err(err)?)?
                    .ok_or_else(||err("failed page missing original claim frontier"))?;
                if input.execution_kind!="EXPORT" || input.artifact_type!="TABULAR_EXPORT" || !input.artifact.starts_with("training-dataset/")
                    || control.after.is_some() || leased.revision>=revision || current.revision>=revision
                    || !matches!(&leased.value,SourceRelativeValue::Source(SourceCell::Generation(c)) if c.binding==*b
                        && matches!(&c.record,Record::Leased(l) if l.position==f.position && l.fence==f.fence && l.until>control.at))
                    || !matches!(&current.value,SourceRelativeValue::Source(SourceCell::Generation(c)) if c.binding==*b
                        && matches!(c.record,Record::Progress{claimed,total} if claimed==f.reported+1 && f.position<claimed
                             && usize::from(total)==input.initial_pages().len()))
                    || self.optional_record(evidence_key(g,&b.tenant,&b.job,f.position).map_err(err)?)?.is_some() {
                    return Err(err("failed page conflicts with original issuance/lease/progress"));
                }
                match self.optional_record(Reported::key(g,b,input.created).map_err(err)?)? {
                    None if f.reported==0 => {},
                    Some(r) if r.revision<revision && matches!(&r.value,SourceRelativeValue::Source(SourceCell::Generation(c))
                        if c.binding==*b && matches!(&c.record,Record::Reported(p) if p.positions.len()==usize::from(f.reported)
                            && !p.positions.contains(&f.position) && p.positions.iter().all(|n|*n<=f.reported))) => {},
                    _=>return Err(err("failed page original report count differs")),
                }
            }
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
