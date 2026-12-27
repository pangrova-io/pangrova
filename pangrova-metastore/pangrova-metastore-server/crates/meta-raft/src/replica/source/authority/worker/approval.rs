//! Only the currently enrolled original Coordinator may approve a table-free task.
//! The verified leaf hash is checked against the selected journal and enrollment.
use super::{InstantValue, WorkerExecutionProofIntent};
use meta_state_machine::source::ReadTaskApproval;
use rustls::{
    crypto::{verify_tls13_signature, CryptoProvider},
    internal::msgs::codec::Codec,
    pki_types::CertificateDer,
    DigitallySignedStruct, SignatureScheme,
};
use sha2::{Digest, Sha256};

/// The service re-encodes its validated root route through the generated protobuf.
pub struct SignedReadTaskApproval {
    pub canonical_root_route: Vec<u8>,
    pub raw: Vec<u8>,
}

impl SignedReadTaskApproval {
    pub const MAX_BYTES: usize = 3072;

    pub(super) fn verify(
        &self,
        intent: &WorkerExecutionProofIntent,
        provider: &CryptoProvider,
    ) -> Option<ReadTaskApproval> {
        if self.raw.len() > Self::MAX_BYTES
            || self.canonical_root_route.is_empty()
            || self.canonical_root_route.len() > 4096
            || !intent.validate()
        {
            return None;
        }
        let mut input = self.raw.as_slice();
        let tenant = text(&mut input)?;
        let principal = text(&mut input)?;
        let acceptance_sha256 = input.split_off(..32)?.try_into().ok()?;
        let worker_id = text(&mut input)?;
        let coordinator_enrollment_revision =
            u64::from_be_bytes(input.split_off(..8)?.try_into().ok()?);
        let millis = i64::from_be_bytes(input.split_off(..8)?.try_into().ok()?);
        if millis <= 0 || coordinator_enrollment_revision == 0 || acceptance_sha256 == [0; 32] {
            return None;
        }
        let leaf = frame(&mut input)?;
        let signed = DigitallySignedStruct::read_bytes(input).ok()?;
        if !matches!(
            signed.scheme,
            SignatureScheme::ECDSA_NISTP256_SHA256
                | SignatureScheme::RSA_PSS_SHA256
                | SignatureScheme::ED25519
        ) {
            return None;
        }
        let prefix = self.raw.get(..self.raw.len().checked_sub(input.len())?)?;
        let mut message = Vec::from(&b"pangrova.table-free-task.v1\0"[..]);
        for value in [
            self.canonical_root_route.as_slice(),
            intent.execution.as_bytes(),
            intent.task_id.as_bytes(),
            intent.owner_id.as_bytes(),
            intent.owner_incarnation.as_bytes(),
        ] {
            message.extend(u32::try_from(value.len()).ok()?.to_be_bytes());
            message.extend_from_slice(value);
        }
        message.extend(intent.fencing_token.to_be_bytes());
        message.extend(intent.original_control_epoch.to_be_bytes());
        message.extend(intent.attempt_sha256);
        message.extend(intent.request_sha256);
        message.extend(intent.seal_sha256);
        message.extend_from_slice(prefix);
        verify_tls13_signature(
            &message,
            &CertificateDer::from(leaf),
            &signed,
            &provider.signature_verification_algorithms,
        )
        .ok()?;
        Some(ReadTaskApproval {
            tenant,
            principal,
            acceptance_sha256,
            worker_id,
            coordinator_enrollment_revision,
            coordinator_certificate_sha256: Sha256::digest(leaf).into(),
            expires_at: InstantValue {
                epoch_second: millis / 1000,
                nano: (millis % 1000) as u32 * 1_000_000,
            },
        })
    }
}

fn frame<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let size = u32::from_be_bytes(input.split_off(..4)?.try_into().ok()?) as usize;
    if size == 0 {
        return None;
    }
    input.split_off(..size)
}

fn text(input: &mut &[u8]) -> Option<String> {
    let value = std::str::from_utf8(frame(input)?).ok()?;
    (!value.contains('\0') && !value.trim().is_empty()).then(|| value.to_owned())
}

#[cfg(test)]
mod tests;
