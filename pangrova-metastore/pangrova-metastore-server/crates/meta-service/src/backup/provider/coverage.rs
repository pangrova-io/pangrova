//! Sole original provider transport: exact retention-only operation once,
//! and distinct read-only same-version reconciliation. No re-use of PUT
//! objects, no latest HEAD, no current-role inference from an old reply.
use super::*;
use crate::backup::codec::coverage::{coverage_admission, coverage_reconcile, coverage_start};
use meta_protocol::receipt::archive::safety::FixedRetentionEvidence;
const CONTROL: usize = 16 * 1024;
fn readback(
    raw: Option<&wire::MetaCoverageExtensionReadback>,
    original: Option<&wire::MetaBackupObjectRevision>,
    required_through: InstantValue,
    prior: InstantValue,
    minimum_observed: InstantValue,
    clock: &dyn TrustedReadClock,
) -> io::Result<FixedRetentionEvidence> {
    let raw = required(raw)?;
    let expected = required(original)?;
    if raw.original.as_ref() != Some(expected) {
        return Err(invalid());
    }
    let reference =
        crate::backup::codec::reference(Some(expected.clone())).map_err(|_| invalid())?;
    let observed = time(required(raw.observed_at)?).map_err(|_| invalid())?;
    let retained = time(required(raw.retained_through)?).map_err(|_| invalid())?;
    if raw.observed_content_sha256.as_slice() != reference.content_sha256
        || observed < minimum_observed
        || observed > clock.now()?
        || retained < prior
    {
        return Err(invalid());
    }
    FixedRetentionEvidence::from_provider_observation(
        &reference,
        observed,
        required_through,
        retained,
        8 * 1024 * 1024,
    )
    .map_err(|_| invalid())
}
impl BackupProviderClient {
    /// Actual root owner calls only after its exact durable START became
    /// known. Java independently commits the unique first Admit before SDK
    /// I/O. Unknown transport result must never call this method again.
    pub(crate) async fn extend_coverage_retention_once(
        &self,
        input: wire::MetaCoverageExtensionStart,
        deadline: ReadDeadline,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> io::Result<(wire::MetaCoverageExtensionAck, FixedRetentionEvidence)> {
        let _permit = permit;
        tokio::time::timeout_at(deadline.monotonic_end(), async {
            let start = coverage_start(Some(input.clone())).map_err(|_| invalid())?;
            if start.absolute_deadline != deadline.absolute_deadline()
                || start.original.size_bytes as u64 > self.0.max_object
            {
                return Err(invalid());
            }
            let (p, c, _one_use) = self.connect(deadline).await?;
            let mut c = c
                .max_encoding_message_size(CONTROL)
                .max_decoding_message_size(CONTROL);
            let mut req = Request::new(input.clone());
            req.set_timeout(deadline.remaining_monotonic());
            let out = c
                .extend_exact_coverage_retention(req)
                .await
                .map_err(|_| invalid())?
                .into_inner();
            if out.original_start.as_ref() != Some(&input)
                || out.admitted_progress_sha256.len() != 32
                || out.admitted_progress_sha256 == [0; 32]
            {
                return Err(invalid());
            }
            let admission = coverage_admission(out.admission.clone()).map_err(|_| invalid())?;
            if admission.started != start.started
                || admission.deadline != start.absolute_deadline
                || admission.prior_progress_sha256 != start.progress
                || admission.provider != p
                || admission.admitted.index <= admission.started.index
                || !admission.started.at_or_before(admission.admitted)
            {
                return Err(invalid());
            }
            let retention = readback(
                out.readback.as_ref(),
                input.original.as_ref(),
                start.required,
                start.before.retained_through,
                start.before.observed_at,
                self.0.resolver.clock.as_ref(),
            )?;
            // Known original ACK/readback is custody, not new authority. Do not
            // perform further remote I/O before returning for original recording.
            Ok((out, retention))
        })
        .await
        .map_err(|_| invalid())?
    }
    /// Explicit current actor/provider read-only reconciliation of the
    /// exact already-admitted unknown original version. Never extends WORM.
    pub(crate) async fn reconcile_coverage_retention(
        &self,
        input: wire::MetaCoverageExtensionReconcile,
        deadline: ReadDeadline,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> io::Result<(
        wire::MetaCoverageExtensionReconciled,
        FixedRetentionEvidence,
    )> {
        let _permit = permit;
        tokio::time::timeout_at(deadline.monotonic_end(), async {
            let claim = coverage_reconcile(input.clone()).map_err(|_| invalid())?;
            if claim.absolute_deadline != deadline.absolute_deadline()
                || claim.original_start.original.size_bytes as u64 > self.0.max_object
            {
                return Err(invalid());
            }
            let (_, c, connection) = self.connect(deadline).await?;
            let mut c = c
                .max_encoding_message_size(CONTROL)
                .max_decoding_message_size(CONTROL);
            let mut req = Request::new(input.clone());
            req.set_timeout(deadline.remaining_monotonic());
            let out = c
                .reconcile_exact_coverage_retention(req)
                .await
                .map_err(|_| invalid())?
                .into_inner();
            if out.request.as_ref() != Some(&input) {
                return Err(invalid());
            }
            let start = &claim.original_start;
            let retention = readback(
                out.readback.as_ref(),
                input
                    .original_start
                    .as_ref()
                    .and_then(|v| v.original.as_ref()),
                start.required,
                start.before.retained_through,
                start.before.observed_at,
                self.0.resolver.clock.as_ref(),
            )?;
            self.finish_read(connection, deadline, None).await?;
            Ok((out, retention))
        })
        .await
        .map_err(|_| invalid())?
    }
}
