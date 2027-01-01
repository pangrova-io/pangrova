// SPDX-License-Identifier: Apache-2.0
//! Evidence-only lookup after current_for_* qualified the active allocation and its
//! succession chain. Never return a retired principal to a write or dispatch caller.
use super::*;
use meta_protocol::managed::format::NativeProofNamespace;

pub(in crate::source) fn matches(
    s: &mut Selected<'_, '_>,
    current: &NativePolicy,
    namespace: &NativeProofNamespace,
) -> io::Result<bool> {
    let sha = namespace.signed_policy_sha256;
    if current.body.commitment().map_err(err)? == sha {
        return Ok(!s.exhausted && current.body.namespace(current.original.clone()).map_err(err)? == *namespace);
    }
    // The current-policy resolver already verified every link and cached these
    // canonical rows in this same Selected view. Only that rooted set may match.
    let Some(origin) = stored(s)? else { return Ok(false) };
    let mut digest = origin.original.qualification.body.commitment().map_err(err)?;
    let active = current.body.commitment().map_err(err)?;
    let mut lower = 0;
    while digest != active {
        let key = published::native_prior_policy_key(s.generation, digest).map_err(err)?;
        let Some((revision, SourceCell::NativePriorPolicy(prior))) = s.table_cell::<SourceCell>(key)?
        else { return Ok(false) };
        if s.exhausted || revision <= lower || revision != prior.retired_at.index
            || !prior.retired_at.at_or_before(s.applied)
            || prior.policy.body.commitment().map_err(err)? != digest
        {
            return Ok(false);
        }
        if digest == sha {
            let old = &prior.policy;
            return Ok(old.body.namespace(old.original.clone()).map_err(err)? == *namespace);
        }
        lower = revision;
        digest = prior.successor_sha256;
    }
    Ok(false)
}
