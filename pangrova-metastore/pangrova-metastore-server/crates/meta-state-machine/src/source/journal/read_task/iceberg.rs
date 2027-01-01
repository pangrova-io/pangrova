// SPDX-License-Identifier: Apache-2.0
//! Read the signed roster and ACL at the same apply cut as the journal,
//! execution owner, Worker, window and participant. No cached authority.
use super::*;
use crate::source::worker::IcebergWriteHead;
use meta_protocol::managed::iceberg::IcebergTaskSelection;

pub(super) fn authorized(
    selected: &mut Selected<'_, '_>,
    approval: &ReadTaskApproval,
    input: &IcebergTaskSelection,
    parent: &published::DdlExecutionOwner,
    task_anchor: &AnchorState,
    now: InstantValue,
    mut expires_at: InstantValue,
    route: &MetaScopeRoute,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(InstantValue, Option<Box<IcebergWriteHead>>,Option<Vec<u8>>)>> {
    if let Some(task)=approval.materialization.as_ref().filter(|task|task.interval.is_some()){
        if !approval.materialization_native{return Ok(None)}
        return Ok(crate::source::apply::refresh::interval_task_authority(selected,parent,approval.acceptance_sha256,task,input,route,now,provider)?
            .map(|(until,head,evidence)|(expires_at.min(until),Some(head),Some(evidence))));
    }
    if let Some(task)=approval.materialization.as_ref().filter(|task|task.dependency.is_some()){
        if !approval.materialization_native{return Ok(None)}
        return Ok(crate::source::apply::refresh::dependency_task_authority(selected,parent,approval.acceptance_sha256,task,input,route,now,provider)?
            .map(|(until,head,evidence)|(expires_at.min(until),Some(head),Some(evidence))));
    }
    let Some(mut request) = input.request(
        &approval.tenant,
        &approval.principal,
        approval.insert.is_some() || approval.iceberg_cdc,
    ) else {
        return Ok(None);
    };
    if let Some(q) = &approval.quality {
        use meta_protocol::managed::iceberg::IcebergReadPurpose;
        use sha2::{Digest, Sha256};
        request.purpose = IcebergReadPurpose::Quality {
            parent: parent.clone(),
            acceptance_sha256: approval.acceptance_sha256,
            child_execution_id: task_anchor.anchor.execution_id.clone(),
            child_token: task_anchor.anchor.fencing_token,
            rule_id: q.rule_id,
            rule_revision: q.rule_revision,
            write_commit_fingerprint: q.write_commit_fingerprint,
        };
        if request.validate().is_err() {
            return Ok(None);
        }
        if q.write_commit_fingerprint.is_some() {
            let Some(until) = quality::write_expiry(selected, &request, route, now, provider)?
            else {
                return Ok(None);
            };
            expires_at = expires_at.min(until);
        }
        let Some(rule) = selected.quality_rule(q.rule_id)? else {
            return Ok(None);
        };
        if <[u8; 32]>::from(Sha256::digest(rule.definition.expression.as_bytes()))
            != q.expression_sha256
        {
            return Ok(None);
        }
    }
    let insert = approval.insert.is_some() || approval.iceberg_cdc;
    let Some(actual) =
        crate::source::read::select_iceberg_input(selected, &request, now, expires_at, insert)?
    else {
        return Ok(None);
    };
    if selected.exhausted {
        return Ok(None);
    }
    let expires = expires_at.min(actual.valid_through);
    if approval.shuffle_native || approval.materialization.is_some() {
        let native_input=if approval.materialization_native || approval.shuffle_native {
            use meta_protocol::managed::iceberg::IcebergInputProvenance;
            let IcebergInputProvenance::NativeMembershipEvidence{namespace,..}=&actual.provenance else{return Ok(None);};
            let Some(policy)=crate::source::apply::native_origin::current_for_table(selected,route,now,provider,&actual.table)? else{return Ok(None);};
            if !crate::source::apply::native_origin::historical::matches(selected, &policy, namespace)? {return Ok(None);}
            // The exact Native root is only returned to the original Worker.
            // Its actual provider archive and official SDK must prove that file.
            let Ok(proof) = meta_protocol::source::materialization::native_input_evidence(input, &actual) else {
                return Ok(None);
            };
            Some(proof)
        } else {
            if !input.admits(&actual){return Ok(None);}
            None
        };
        if approval.shuffle_native {
            if approval.remote_shuffle.is_none() || approval.materialization.is_some() || insert
                || approval.materialization_native || approval.quality.is_some() || selected.exhausted {
                return Ok(None);
            }
            return Ok(Some((expires, None, native_input)));
        }
        let Some(task) = &approval.materialization else { return Ok(None); };
        let Some((until, head)) = crate::source::apply::refresh::task_authority(
            selected,
            parent,
            approval.acceptance_sha256,
            task,
            input,
            route,
            now,
            provider,
        )?
        else {
            return Ok(None);
        };
        return Ok(Some((expires.min(until), Some(head),native_input)));
    }
    if let Some(selection)=&approval.projected {
        return Ok(super::projected::authorized(selected,&approval.principal,selection,input,&actual,now,expires)?
                .map(|until|(until,None,None)));
    }
    if let Some(selection) = &approval.indexed {
        return Ok(super::scalar::authorized(
            selected,
            &approval.principal,
            selection,
            input,
            &actual,
        )?
        .then_some((expires,None,None)));
    }
    if !insert {
        return Ok(input.admits(&actual).then_some((expires,None,None)));
    }
    if !input.matches_write_target(&actual)
        || approval.iceberg_cdc && !input.matches_unfiltered_target(&actual)
    {
        return Ok(None);
    }
    let head = IcebergWriteHead {
        canonical_metadata_ref: actual.metadata_reference().map_err(err)?,
        table_location: actual.table.location,
        metadata_location: actual.table.metadata_location,
        format_version: actual.table.format_version,
    };
    Ok(Some((expires,Some(Box::new(head)),None)))
}

/// Reconstruct the signed partition directly from the frozen physical enrollment.
pub(super) fn cdc(
    selected: &mut Selected<'_, '_>,
    approval: &ReadTaskApproval,
    input: &IcebergTaskSelection,
    query: &str,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let Some(window) = crate::source::journal::cdc::active(
        selected,
        query,
        &approval.tenant,
        &approval.principal,
        now,
        None,
    )?
    else {
        return Ok(None);
    };
    if !window.admits_table(input.table_uuid) {
        return Ok(None);
    }
    let enrollment = window.enrollment;
    let run = window.run;
    let t = &enrollment.identity.table;
    if run.authorization_revision != input.authorization_revision
        || t.catalog != input.catalog
        || t.schema != input.schema
        || t.table != input.table
        || t.tenant != approval.tenant
    {
        return Ok(None);
    }
    let mut h = Sha256::new();
    h.update(b"pangrova-iceberg-cdc-input-v1\0");
    for part in [
        &enrollment.identity.name,
        &enrollment.provider,
        &enrollment.incarnation,
    ] {
        h.update((part.len() as u32).to_be_bytes());
        h.update(part.as_bytes());
    }
    h.update(run.stream_epoch.to_be_bytes());
    h.update(run.topic);
    h.update(run.partition.to_be_bytes());
    h.update(run.start.to_be_bytes());
    h.update(run.end.to_be_bytes());
    Ok((input.data_sha256 == <[u8; 32]>::from(h.finalize())).then_some(window.until))
}
