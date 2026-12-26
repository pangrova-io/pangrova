//! Offline operator transport for the original signed emergency intent.
//! Does not open local Raft/storage or mint an administrator identity.
use super::transport::{endpoint, parse_timeout};
use crate::{
    config_model::{invalid, read_local},
    system_clock::SystemReadClock,
};
use meta_protocol::{
    command_model::InstantValue,
    root_emergency::{MAX_EMERGENCY_BODY_BYTES, RootEmergencyIntent, RootEmergencyReceipt},
    rpc as wire,
};
use meta_raft::state_machine::{
    TrustedReadClock,
    read_deadline::{DeadlineFailure, ReadDeadline},
};
use std::{io, path::Path, time::Duration};
pub const USAGE: &str = "meta-server <submit-root-emergency|resolve-root-emergency> <https-endpoint> <tls-server-name> <server-leaf-sha256-hex> <ca.pem> <new-admin.pem> <new-admin.key> <canonical-intent.bin> <raw-operator-public-key> <detached-signature> <timeout-ms>";
fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn outcome_timeout() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "original emergency outcome unknown; use resolve-root-emergency with the exact original intent, never reissue automatically",
    )
}

fn clock_error(failure: DeadlineFailure) -> io::Error {
    match failure {
        DeadlineFailure::Exceeded => outcome_timeout(),
        DeadlineFailure::ClockRegressed => io::Error::other("operator clock invalid or regressed"),
    }
}

// Only submission is bounded by the signed window. Resolution is a new
// read of the same original receipt and remains valid after that window.
fn operator_deadline(
    now: InstantValue,
    cap: Duration,
    submission: Option<(InstantValue, InstantValue)>,
) -> io::Result<ReadDeadline> {
    let millis =
        i64::try_from(cap.as_millis()).map_err(|_| invalid("operator deadline overflow"))?;
    let mut until = meta_protocol::state_model::plus_millis(now, millis)
        .map_err(|_| invalid("invalid operator deadline"))?;
    if let Some((not_before, expires)) = submission {
        if now < not_before {
            return Err(invalid(
                "signed emergency submission window has not started",
            ));
        }
        until = until.min(expires);
    }
    ReadDeadline::start(now, until).map_err(clock_error)
}

fn unavailable(value: wire::RootRecoveryUnavailable) -> io::Error {
    use wire::RootRecoveryUnavailableReason as Reason;
    let reason = value.reason();
    let kind = match reason {
        Reason::PermissionDenied => io::ErrorKind::PermissionDenied,
        Reason::Deadline => return outcome_timeout(),
        Reason::Unspecified => io::ErrorKind::InvalidData,
        _ => io::ErrorKind::WouldBlock,
    };
    io::Error::new(
        kind,
        format!(
            "original emergency receipt unavailable ({}); no new intent or automatic retry",
            reason.as_str_name()
        ),
    )
}

fn rpc_error(status: tonic::Status) -> io::Error {
    if status.code() == tonic::Code::DeadlineExceeded {
        return outcome_timeout();
    }
    io::Error::other(format!(
        "emergency RPC failed ({:?}); resolve the exact original intent, never reissue automatically",
        status.code()
    ))
}

pub(crate) fn receipt_result(
    intent: &RootEmergencyIntent,
    result: wire::RootEmergencyRecoveryResponse,
) -> io::Result<Vec<u8>> {
    use wire::root_emergency_recovery_response::Result;
    let value = match result.result {
        Some(Result::Receipt(value)) => value,
        Some(Result::Unavailable(reason)) => return Err(unavailable(reason)),
        None => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "missing emergency RPC outcome",
            ));
        }
    };
    let r = RootEmergencyReceipt::decode(
        &value.canonical_receipt,
        RootEmergencyReceipt::MAX_PAYLOAD_BYTES,
    )
    .map_err(ioerr)?;
    let cut = value
        .observed_applied
        .ok_or_else(|| invalid("missing actual committed receipt cut"))?;
    let expected_version = match &intent.old_anchor {
        None => 1,
        Some(old) => old
            .version
            .checked_add(1)
            .ok_or_else(|| invalid("original anchor version overflow"))?,
    };
    let a = &r.anchor;
    if a.owner_id != intent.new_administrator.logical_id
        || a.owner_incarnation != intent.new_administrator.process_incarnation
        || a.fencing_token <= intent.old_anchor.as_ref().map_or(0, |v| v.token)
        || r.anchor_version != expected_version
        || a.acquired_at < intent.not_before
        || a.acquired_at >= intent.absolute_deadline
        || a.expires_at
            != meta_protocol::state_model::plus_millis(a.acquired_at, intent.lease_millis)
                .map_err(ioerr)?
    {
        return Err(invalid(
            "receipt anchor differs from exact original signed transition",
        ));
    }
    if cut.term.is_none()
        || cut.node_id.is_none()
        || cut.index.is_none_or(|v| v < r.applied_revision)
        || r.operation_id != intent.operation_id
        || r.intent_sha256 != intent.digest().map_err(ioerr)?
        || r.absolute_deadline != intent.absolute_deadline
        || r.previous_certificate != intent.old_certificate
        || r.previous_enrollment_revision != intent.old_enrollment_revision
        || r.new_certificate != intent.new_administrator.certificate_sha256
    {
        return Err(invalid(
            "receipt differs from exact original signed emergency",
        ));
    }
    Ok(value.canonical_receipt)
}
pub async fn run(args: &[String]) -> io::Result<Vec<u8>> {
    run_with_clock(args, &SystemReadClock::default()).await
}
pub(crate) async fn run_with_clock(
    args: &[String],
    clock: &dyn TrustedReadClock,
) -> io::Result<Vec<u8>> {
    if args.len() != 11
        || args.iter().any(|v| v.len() > 4096)
        || !matches!(
            args[0].as_str(),
            "submit-root-emergency" | "resolve-root-emergency"
        )
    {
        return Err(invalid(USAGE));
    }
    let cap = parse_timeout(&args[10])?;
    let original = wire::SignedRootEmergencyIntent {
        canonical_body: read_local(Path::new(&args[7]), MAX_EMERGENCY_BODY_BYTES, false)?,
        operator_public_key: read_local(Path::new(&args[8]), 32, false)?,
        detached_signature: read_local(Path::new(&args[9]), 64, false)?,
    };
    if original.operator_public_key.len() != 32 || original.detached_signature.len() != 64 {
        return Err(invalid("invalid exact signed emergency dimensions"));
    }
    let intent = RootEmergencyIntent::decode(&original.canonical_body).map_err(ioerr)?;
    let endpoint = endpoint(&args[1..7])?;
    let submit = args[0] == "submit-root-emergency";
    let limit = operator_deadline(
        clock.now()?,
        cap,
        submit.then_some((intent.not_before, intent.absolute_deadline)),
    )?;
    let deadline = limit.absolute_deadline();
    let request = async {
        let channel = endpoint
            .connect_timeout(cap)
            .timeout(cap)
            .connect()
            .await
            .map_err(ioerr)?;
        limit.check(clock.now()?, None).map_err(clock_error)?;
        let mut client =
            wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(
                channel,
            );
        let result = if submit {
            client
                .recover_root_administrator(wire::RecoverRootAdministratorRequest {
                    original: Some(original),
                })
                .await
                .map_err(rpc_error)?
                .into_inner()
        } else {
            client
                .resolve_root_administrator_recovery(
                    wire::ResolveRootAdministratorRecoveryRequest {
                        original: Some(original),
                        absolute_deadline: Some(wire::AnchorInstant {
                            epoch_second: Some(deadline.epoch_second),
                            nano: Some(deadline.nano),
                        }),
                    },
                )
                .await
                .map_err(rpc_error)?
                .into_inner()
        };
        let receipt = receipt_result(&intent, result)?;
        // timeout_at can return an already-ready future after a scheduler
        // stall. Confirm both clocks again before printing any receipt.
        limit.check(clock.now()?, None).map_err(clock_error)?;
        Ok(receipt)
    };
    tokio::time::timeout_at(limit.monotonic_end(), request)
        .await
        .map_err(|_| outcome_timeout())?
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_operator_timeout_bound() {
        for bad in ["0", "5001", "-1", "+1", "no", "", "18446744073709551616"] {
            assert_eq!(
                parse_timeout(bad).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
        assert_eq!(parse_timeout("1").unwrap(), Duration::from_millis(1));
        assert_eq!(parse_timeout("5000").unwrap(), Duration::from_secs(5));
        let start = InstantValue {
            epoch_second: 9,
            nano: 999_000_000,
        };
        let local = operator_deadline(start, Duration::from_millis(1), None).unwrap();
        assert_eq!(
            local.absolute_deadline(),
            InstantValue {
                epoch_second: 10,
                nano: 0
            }
        );
        let overflow = InstantValue {
            epoch_second: i64::MAX,
            nano: 999_000_000,
        };
        assert!(operator_deadline(overflow, Duration::from_millis(1), None).is_err());
    }

    #[test]
    fn only_submission_needs_a_current_signed_window() {
        let at = |epoch_second| InstantValue {
            epoch_second,
            nano: 0,
        };
        let cap = Duration::from_secs(5);
        let signed = Some((at(10), at(12)));
        let early = operator_deadline(at(9), cap, signed).unwrap_err();
        assert_eq!(early.kind(), io::ErrorKind::InvalidInput);
        let valid = operator_deadline(at(10), cap, signed).unwrap();
        assert_eq!(valid.absolute_deadline(), at(12));
        assert_eq!(valid.check(at(12), None), Err(DeadlineFailure::Exceeded));
        let late = operator_deadline(at(12), cap, signed).unwrap_err();
        assert_eq!(late.kind(), io::ErrorKind::TimedOut);
        assert!(late.to_string().contains("resolve-root-emergency"));
        let resolve = operator_deadline(at(12), cap, None).unwrap();
        assert_eq!(resolve.absolute_deadline(), at(17));
        assert_eq!(
            resolve.check(at(11), None),
            Err(DeadlineFailure::ClockRegressed)
        );
    }

    #[test]
    fn typed_failure_and_transport_errors_do_not_expose_server_text_or_suggest_retry() {
        use wire::RootRecoveryUnavailableReason as Reason;
        for (reason, kind) in [
            (Reason::PermissionDenied, io::ErrorKind::PermissionDenied),
            (Reason::Deadline, io::ErrorKind::TimedOut),
            (Reason::Unspecified, io::ErrorKind::InvalidData),
            (Reason::NoQuorum, io::ErrorKind::WouldBlock),
        ] {
            assert_eq!(
                unavailable(wire::RootRecoveryUnavailable {
                    reason: reason as i32
                })
                .kind(),
                kind
            );
        }
        let error = rpc_error(tonic::Status::unavailable("untrusted remote detail"));
        assert!(!error.to_string().contains("untrusted remote detail"));
        assert!(
            error
                .to_string()
                .contains("resolve the exact original intent")
        );
    }
}
