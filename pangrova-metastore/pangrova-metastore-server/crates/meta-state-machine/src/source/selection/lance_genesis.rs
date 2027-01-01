// SPDX-License-Identifier: Apache-2.0
//! No accepted base is not proof of an empty source. Reopen its actual DDL, physical claim and namespace.
use super::*;
use meta_protocol::source::lance::{self, namespace::Name, retention::Coverage, Slot};
impl Selected<'_, '_> {
    /// The signed event CREATE reserves its name at version zero. It becomes
    /// discoverable only with the independently observed MemWAL event head.
    pub(in crate::source) fn pending_event(
        &mut self, head: &published::SourceHead,
    ) -> io::Result<bool> {
        if head.version != 0 {return Ok(false)}
        let key=lance::declaration_key(self.generation,head.source.table_uuid().map_err(err)?).map_err(err)?;
        let Some(SourceCell::LanceDeclaration(row))=self.source(key)? else {
            return Err(err("unverified zero-version Lance declaration"));
        };
        let Slot::Document(d)=*row else {return Err(err("invalid Lance declaration"))};
        if d.initial()!=*head {return Err(err("foreign zero-version Lance head"))}
        Ok(d.event_table())
    }

    pub(in crate::source) fn original_lance_genesis(
        &mut self,
        head: &published::SourceHead,
    ) -> io::Result<Option<meta_protocol::index::Hash>> {
        let g = self.generation;
        let source = &head.source;
        if head.version != 0
            || head.rows != 0
            || head.head_revision != 1
            || head.ordinary.is_some()
            || head.accepted.is_some()
        {
            return Ok(None);
        }
        let id = source.table_uuid().map_err(err)?;
        let Some((declared, SourceCell::LanceDeclaration(slot))) =
            self.table_cell::<SourceCell>(lance::declaration_key(g, id).map_err(err)?)?
        else {
            return Ok(None);
        };
        let Slot::Document(d) = *slot else {
            return Ok(None);
        };
        let name = Name::for_source(source);
        let physical = Slot::Physical(source.clone());
        let Some((created, SourceCell::LanceDeclaration(p))) =
            self.table_cell::<SourceCell>(physical.key(g).map_err(err)?)?
        else {
            return Ok(None);
        };
        let Some(SourceCell::BlobRetentionCoverage(coverage)) =
            self.source(Coverage::key_for(g, id).map_err(err)?)?
        else {
            return Ok(None);
        };
        if self.exhausted
            || d.event_table() || d.initial() != *head
            || p.as_ref() != &physical
            || declared != created
            || coverage.table != id
            || coverage.declared_revision != declared
            || coverage.declaration != d.declaration_sha256
            || coverage.accepted != 0
        {
            return Ok(None);
        }
        let live = matches!(self.source(name.key(g).map_err(err)?)?, Some(SourceCell::LanceNamespace(row)) if row.live && row.name == name);
        Ok((live && !self.exhausted).then_some(d.declaration_sha256))
    }

    /// An imported pending write is not evidence that any original GENESIS task ran. Join the
    /// complete issued/terminal partition roster from this same pinned view before each new stage.
    pub(in crate::source) fn elected_lance_genesis(
        &mut self,
        head: &published::SourceHead,
        journal: &published::OriginalWriteJournal, now:meta_protocol::command::InstantValue,
    ) -> io::Result<Option<meta_protocol::index::Hash>> {
        let Some(declaration)=self.original_lance_genesis(head)? else{return Ok(None);};
        Ok(self.has_sql_blob_election(head,journal,now)?.then_some(declaration))
    }

    pub(in crate::source) fn positive_sql_blob(&mut self, head:&published::SourceHead,
            now:meta_protocol::command::InstantValue)->io::Result<bool>{
        Ok(head.version>0 && super::super::apply::lance_declaration::positive_blob::select(self,head,now)?.is_some())
    }

    /// A positive successor never borrows the old eager task's vote or an ordinary SDK head.
    pub(in crate::source) fn has_sql_blob_election(&mut self, head:&published::SourceHead,
            journal:&published::OriginalWriteJournal,now:meta_protocol::command::InstantValue)->io::Result<bool>{
        use meta_protocol::source::task::{elect_original_cohort, OriginalTaskSource};
        let g = self.generation;
        let exec = &journal.execution_id;
        let Some(SourceCell::TaskPlan(plan)) =
            self.source(published::original_task_plan_key(g, exec).map_err(err)?)?
        else {
            return Ok(false);
        };
        if !(matches!(&plan.source,OriginalTaskSource::LanceGenesis(source) if source==&head.source && head.version==0)
                || plan.source.lance().ok()==Some(&head.source) && !matches!(&plan.source,OriginalTaskSource::LanceGenesis(_)) && head.version>0)
            || !self.original_retained_task(&plan.authority,head,now)?
            || journal.source != head.source
            || plan.execution != *exec
            || plan.principal != journal.principal
            || plan.owner != journal.owner_id
            || plan.owner_incarnation != journal.owner_incarnation
            || plan.fence != journal.fence
            || plan.authorization_receipt_sha256 != journal.authorization_receipt_sha256
            || plan.base_version != head.version
            || plan.base_head_revision != head.head_revision
            || plan.base_schema_sha256 != head.schema_sha256
        {
            return Ok(false);
        }
        let mut roster = Vec::with_capacity(plan.partitions.len());
        for &(stage, part) in &plan.partitions {
            let Some(SourceCell::TaskPartition(slot)) = self.source(
                published::original_task_partition_key(g, exec, stage, part).map_err(err)?,
            )?
            else {
                return Ok(false);
            };
            let Some(SourceCell::Task(task)) =
                self.source(published::original_task_key(g, exec, &slot.task_id).map_err(err)?)?
            else {
                return Ok(false);
            };
            if slot.require_task(&task).is_err() || task.terminal.is_none() {
                return Ok(false);
            }
            roster.push(task);
        }
        let Ok(cohort) = elect_original_cohort(&plan, &roster) else {
            return Ok(false);
        };
        if self.exhausted
            || cohort.commitment().map_err(err)? != journal.elected_cohort_sha256
            || cohort.fragments_sha256().map_err(err)? != journal.elected_fragments_sha256
            || cohort.rows().map_err(err)? != journal.elected_rows
        {
            return Ok(false);
        }
        Ok(true)
    }
}
