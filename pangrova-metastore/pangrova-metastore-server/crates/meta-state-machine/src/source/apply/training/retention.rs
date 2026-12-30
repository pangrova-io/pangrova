// SPDX-License-Identifier: Apache-2.0
//! Read the immutable terminal result and all issued work from one source cut.
use super::*;
use meta_protocol::source::generation::{
    control, evidence::evidence_key, evidence::publication_key, lease::lease_key, Record,
};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Export {
    Waiting,
    Published,
    Cancelled(u32),
    Failed(u32),
}

pub(super) fn disposition(selected: &mut Selected<'_, '_>, row: &Row) -> io::Result<Export> {
    let tenant = row.id.tenant.as_str();
    let job = row.control.job.as_str();
    if row.control.stage < 5 || job.is_empty() {
        return Ok(Export::Waiting);
    }
    let g = selected.generation;
    use meta_protocol::source::generation::execution_digest;
    use std::fmt::Write;
    let mut execution=String::from("artifact:");
    for b in execution_digest(tenant,job){write!(&mut execution,"{b:02x}").map_err(err)?;}
    // Neither wall-clock expiry nor worker completion is an execution-retirement receipt.
    if !selected.execution_anchor(&execution,|_|true)?.is_some_and(|(_,a)|a.retired) {
        return Ok(Export::Waiting);
    }
    let published = publication_key(g, tenant, job).map_err(err)?;
    if let Some(cell) = selected.source(published)? {
        return match cell {
            SourceCell::Generation(v)
                if v.binding.tenant == tenant && v.binding.job == job
                    && matches!(v.record, Record::Published(_)) => Ok(Export::Published),
            _ => Err(err("foreign Dataset publication")),
        };
    }
    // Cancellation prevents new issues. A lease that never reached issuance has
    // no external effect. A dispatched page still owns the input until drain.
    let key = control::key(g, tenant, job).map_err(err)?;
    let Some(SourceCell::Generation(marker)) = selected.source(key)? else {
        return Ok(Export::Waiting);
    };
    let Record::Control(state) = marker.record else {
        return Err(err("wrong Dataset scheduling marker"));
    };
    if state.after.is_some() {
        return Ok(Export::Waiting);
    }
    let Some(bytes) = crate::source::generation::original(selected, tenant, job)? else {
        return Ok(Export::Waiting);
    };
    let input = marker.binding.decode(&bytes).map_err(err)?;
    if input.tenant != tenant || input.job != job || input.principal != row.principal {
        return Err(err("foreign Dataset export"));
    }
    let mut receipts = 0;
    for position in 0..u16::try_from(input.initial_pages().len()).map_err(err)? {
        let key = evidence_key(g, tenant, job, position).map_err(err)?;
        let Some(issued) = selected.source(key)? else {
            if selected.exhausted {
                return Ok(Export::Waiting);
            }
            continue;
        };
        let key = lease_key(g, tenant, job, position).map_err(err)?;
        let (SourceCell::Generation(issued), Some(SourceCell::Generation(grant))) =
            (issued, selected.source(key)?)
        else {
            return Ok(Export::Waiting);
        };
        let (Record::Evidence(actual), Record::Leased(lease)) = (issued.record, grant.record) else {
            return Err(err("invalid Dataset issuance"));
        };
        if issued.binding != marker.binding || grant.binding != marker.binding
            || position != lease.position
        {
            return Err(err("foreign Dataset grant"));
        }
        actual.verify(&lease, &input).map_err(err)?;
        // A future standalone drain must also account for every external output.
        if actual.completed.is_none() {
            return Ok(Export::Waiting);
        }
        receipts += 1;
    }
    if let Some(f)=state.failure {
        return Ok(if u32::from(f.reported)==receipts{Export::Failed(receipts)}else{Export::Waiting});
    }
    Ok(Export::Cancelled(receipts))
}
