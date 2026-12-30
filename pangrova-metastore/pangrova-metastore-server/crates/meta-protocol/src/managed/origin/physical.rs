// SPDX-License-Identifier: Apache-2.0
//! Original byte custody for the *existing* native namespace qualifier. Nothing
//! here creates a name, elects an SDK writer, or infers that old names are absent.
use super::{
    InstallNativeProofPolicy, NativeOriginalNameBaseline, MAX_NATIVE_ORIGIN_WIRE_BYTES,
    MAX_ORIGINAL_OWNER_ROSTER_BYTES,
};
use crate::{
    command::MetaScopeRoute, index::Hash, managed::format::NativeProofNamespace,
    object::ImmutableObjectRef, source::policy::SourceScopePolicy, storage::CodecError,
};
use sha2::{Digest, Sha256};
use std::io::Read;

/// Implement only using the already selected, versioned object route. Return
/// the separately observed *actual* revision (not an echo of a requested key).
/// A caller owns the deadline, I/O budget, allowed provider and route lifetime.
pub trait NativeOriginRead {
    type Body: Read;
    fn open_original(
        &mut self,
        expected: &ImmutableObjectRef,
    ) -> Result<(ImmutableObjectRef, Self::Body), CodecError>;
    fn require_current(&mut self) -> Result<(), CodecError>;
}

/// Handles are private so a digest or signature alone cannot become an
/// observation. The outcome proves original bytes, *not* exclusive control or
/// baseline completeness: provider-specific semantic reconciliation still
/// precedes any install, and a historical root is not an entire traversed tree.
pub struct NativeOriginBytes {
    physical_sha256: Hash,
    namespace: NativeProofNamespace,
    origin: ImmutableObjectRef,
    roster: ImmutableObjectRef,
    provider: ImmutableObjectRef,
    names: ImmutableObjectRef,
    historical_root: Option<ImmutableObjectRef>,
}

impl NativeOriginBytes {
    pub fn physical_sha256(&self) -> Hash {
        self.physical_sha256
    }
    pub fn namespace(&self) -> &NativeProofNamespace {
        &self.namespace
    }
    pub fn origin(&self) -> &ImmutableObjectRef {
        &self.origin
    }
    pub fn owner_roster(&self) -> &ImmutableObjectRef {
        &self.roster
    }
    pub fn provider_evidence(&self) -> &ImmutableObjectRef {
        &self.provider
    }
    pub fn name_evidence(&self) -> &ImmutableObjectRef {
        &self.names
    }
    pub fn historical_root(&self) -> Option<&ImmutableObjectRef> {
        self.historical_root.as_ref()
    }
}

/// Inspect initial qualification as a selected native observer. Verify both
/// original signers, both exact current enrollments and the requested actor
/// BEFORE any storage I/O. The enclosing source admission still owns the root
/// administrator/transport authorization; this method does not admit a command.
pub fn read_initial<R: NativeOriginRead>(
    request: &InstallNativeProofPolicy,
    crypto: &rustls::crypto::CryptoProvider,
    operator_pin: Hash,
    selected_policy: &SourceScopePolicy,
    root: &MetaScopeRoute,
    registry: &MetaScopeRoute,
    source: &MetaScopeRoute,
    selected_writer: (&[u8], &[u8]),
    selected_observer: (&[u8], &[u8]),
    observer_certificate: Hash,
    max_owners: u64,
    max_total_bytes: u64,
    reader: &mut R,
) -> Result<NativeOriginBytes, CodecError> {
    let Some(origin) = request.read_original_plan() else {
        return Err(CodecError::Kind);
    };
    let policy = &request.qualification;
    if observer_certificate != policy.body.observer.certificate_sha256 {
        return Err(CodecError::Inconsistent);
    }
    let namespace = policy.verify(crypto, operator_pin, selected_policy, root, source)?;
    policy
        .body
        .require_actors(root, registry, source, selected_writer, selected_observer)?;
    origin.verify_signatures(
        policy,
        max_owners,
        crypto,
        operator_pin,
        selected_policy.native_release_signer_sha256,
    )?;
    let signed_policy = policy.original_wire()?;
    let signed_origin = origin.original_wire()?;
    let allocation = &origin.body.allocation;
    let historical_root = match &origin.body.baseline {
        NativeOriginalNameBaseline::FreshExclusive => None,
        NativeOriginalNameBaseline::CompleteHistorical { root } => Some(&root.object),
    };
    let mut artifacts = vec![
        (
            &policy.original,
            Some(signed_policy.as_slice()),
            crate::managed::policy::MAX_NATIVE_SIGNED_POLICY_WIRE_BYTES,
        ),
        (
            &origin.original,
            Some(signed_origin.as_slice()),
            MAX_NATIVE_ORIGIN_WIRE_BYTES,
        ),
        (
            &allocation.owner_roster,
            None,
            MAX_ORIGINAL_OWNER_ROSTER_BYTES,
        ),
        (
            &allocation.provider_authority_evidence,
            None,
            MAX_ORIGINAL_OWNER_ROSTER_BYTES,
        ),
        (
            &origin.body.complete_original_name_evidence,
            None,
            MAX_ORIGINAL_OWNER_ROSTER_BYTES,
        ),
    ];
    if let Some(r) = historical_root {
        artifacts.push((r, None, crate::index::pages::MAX_PAGE_BYTES as u64));
    }
    let mut bytes = 0u64;
    for (object, _, limit) in &artifacts {
        object.validate(*limit)?;
        bytes = bytes
            .checked_add(
                object
                    .size_bytes
                    .try_into()
                    .map_err(|_| CodecError::Bounds)?,
            )
            .ok_or(CodecError::Bounds)?;
    }
    if bytes > max_total_bytes {
        return Err(CodecError::Bounds);
    }
    reader.require_current()?;
    for (object, expected_bytes, _) in artifacts {
        verify_object(reader, object, expected_bytes)?;
    }
    reader.require_current()?;
    Ok(NativeOriginBytes {
        physical_sha256: request.physical_commitment()?,
        namespace,
        origin: origin.original.clone(),
        roster: allocation.owner_roster.clone(),
        provider: allocation.provider_authority_evidence.clone(),
        names: origin.body.complete_original_name_evidence.clone(),
        historical_root: historical_root.cloned(),
    })
}

fn verify_object<R: NativeOriginRead>(
    reader: &mut R,
    expected: &ImmutableObjectRef,
    canonical: Option<&[u8]>,
) -> Result<(), CodecError> {
    reader.require_current()?;
    let (actual, mut body) = reader.open_original(expected)?;
    if actual != *expected {
        return Err(CodecError::Inconsistent);
    }
    let size: u64 = actual
        .size_bytes
        .try_into()
        .map_err(|_| CodecError::Bounds)?;
    if canonical.is_some_and(|value| value.len() as u64 != size) {
        return Err(CodecError::Bounds);
    }
    let mut hash = Sha256::new();
    let mut offset = 0u64;
    let mut block = [0; 32768];
    while offset < size {
        reader.require_current()?;
        let permitted = (size - offset).min(block.len() as u64) as usize;
        let n = body
            .read(&mut block[..permitted])
            .map_err(|_| CodecError::Truncated)?;
        if n == 0 || n > permitted {
            return Err(CodecError::Truncated);
        }
        if let Some(value) = canonical {
            let start = usize::try_from(offset).map_err(|_| CodecError::Bounds)?;
            if value.get(start..start + n) != Some(&block[..n]) {
                return Err(CodecError::Checksum);
            }
        }
        hash.update(&block[..n]);
        offset += n as u64;
    }
    reader.require_current()?;
    if body
        .read(&mut block[..1])
        .map_err(|_| CodecError::Truncated)?
        != 0
        || <Hash>::from(hash.finalize()) != actual.content_sha256
    {
        return Err(CodecError::Checksum);
    }
    reader.require_current()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::ObjectProvider;
    use std::io::Cursor;

    struct Version {
        actual: ImmutableObjectRef,
        bytes: Vec<u8>,
        checkpoints: usize,
        stop_after: Option<usize>,
    }

    impl NativeOriginRead for Version {
        type Body = Cursor<Vec<u8>>;
        fn open_original(
            &mut self,
            _: &ImmutableObjectRef,
        ) -> Result<(ImmutableObjectRef, Self::Body), CodecError> {
            Ok((self.actual.clone(), Cursor::new(self.bytes.clone())))
        }
        fn require_current(&mut self) -> Result<(), CodecError> {
            self.checkpoints += 1;
            if self.stop_after.is_some_and(|max| self.checkpoints > max) {
                Err(CodecError::Inconsistent)
            } else {
                Ok(())
            }
        }
    }

    #[test]
    fn only_complete_exact_live_original_bytes_are_observed() {
        for provider in [ObjectProvider::S3, ObjectProvider::Oss] {
            let original = vec![0x31; 70_000];
            let selected = ImmutableObjectRef {
                provider,
                scope_sha256: [1; 32],
                object_key: "proof/original".into(),
                version_id: "v13".into(),
                size_bytes: original.len() as i64,
                content_sha256: meta_common::digest::sha256(&original),
            };
            let each = || Version {
                actual: selected.clone(),
                bytes: original.clone(),
                checkpoints: 0,
                stop_after: None,
            };
            assert!(verify_object(&mut each(), &selected, Some(&original)).is_ok());
            let mut short = each();
            short.bytes.pop();
            assert!(verify_object(&mut short, &selected, None).is_err());
            let mut long = each();
            long.bytes.push(10);
            assert!(verify_object(&mut long, &selected, None).is_err());
            let mut changed = each();
            changed.bytes[69_999] ^= 2;
            assert!(verify_object(&mut changed, &selected, None).is_err());
            let mut sibling = each();
            sibling.actual.version_id = "v14".into();
            assert!(verify_object(&mut sibling, &selected, None).is_err());
            let mut cancelled = each();
            cancelled.stop_after = Some(2);
            assert!(verify_object(&mut cancelled, &selected, None).is_err());
            let mut foreign = original.clone();
            foreign[69_999] ^= 2;
            assert!(verify_object(&mut each(), &selected, Some(&foreign)).is_err());
        }
    }
}
