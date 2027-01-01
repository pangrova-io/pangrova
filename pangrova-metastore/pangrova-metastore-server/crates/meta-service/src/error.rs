//! Central client/provider/status error classification for meta-service.
//! All in-band reason fields use generated protobuf enums so wire values stay
//! identical to the original protocol; no handler hand-writes reason numbers.
use meta_protocol::{
    root::actor::RootActorRejection, rpc as wire, source::publication::SourceAuthorityRejection,
    task::window::TaskWindowRejection,
};
use meta_raft::replica::ReadFailure;
use std::{io, io::ErrorKind};
use tonic::Status;

/// Stable client-visible classification shared by clients, providers and
/// host status conversion. No server-provided text is required to classify.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErrorClass {
    InvalidArgument,
    PermissionDenied,
    Unauthenticated,
    NotFound,
    Conflict,
    Capacity,
    DeadlineExceeded,
    NoQuorum,
    StaleRoute,
    ClockRegression,
    Unavailable,
    Unsupported,
    Internal,
}

impl ErrorClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidArgument => "invalid_argument",
            Self::PermissionDenied => "permission_denied",
            Self::Unauthenticated => "unauthenticated",
            Self::NotFound => "not_found",
            Self::Conflict => "conflict",
            Self::Capacity => "capacity_exhausted",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::NoQuorum => "no_quorum",
            Self::StaleRoute => "stale_route",
            Self::ClockRegression => "clock_regression",
            Self::Unavailable => "unavailable",
            Self::Unsupported => "unsupported",
            Self::Internal => "internal",
        }
    }

    pub fn from_read_failure(failure: ReadFailure) -> Self {
        match failure {
            ReadFailure::PermissionDenied => Self::PermissionDenied,
            ReadFailure::StaleRoute => Self::StaleRoute,
            ReadFailure::DeadlineExceeded => Self::DeadlineExceeded,
            ReadFailure::NoQuorum => Self::NoQuorum,
            ReadFailure::Unavailable => Self::Unavailable,
        }
    }

    /// `TimedOut`/`DeadlineExceeded` always classify as `deadline_exceeded` and
    /// malformed payloads as `invalid_argument`. Permission, authentication and
    /// availability keep their distinct semantics.
    pub fn from_io_kind(kind: ErrorKind) -> Self {
        match kind {
            ErrorKind::InvalidInput | ErrorKind::InvalidData => Self::InvalidArgument,
            ErrorKind::PermissionDenied => Self::PermissionDenied,
            ErrorKind::NotFound => Self::NotFound,
            ErrorKind::AlreadyExists => Self::Conflict,
            ErrorKind::TimedOut => Self::DeadlineExceeded,
            ErrorKind::StorageFull | ErrorKind::QuotaExceeded => Self::Capacity,
            ErrorKind::Unsupported => Self::Unsupported,
            ErrorKind::WouldBlock
            | ErrorKind::ConnectionRefused
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::NotConnected
            | ErrorKind::BrokenPipe
            | ErrorKind::AddrInUse
            | ErrorKind::AddrNotAvailable
            | ErrorKind::Interrupted
            | ErrorKind::UnexpectedEof
            | ErrorKind::Other => Self::Unavailable,
            _ => Self::Internal,
        }
    }

    pub fn from_status(status: &Status) -> Self {
        match status.code() {
            tonic::Code::InvalidArgument
            | tonic::Code::FailedPrecondition
            | tonic::Code::OutOfRange => Self::InvalidArgument,
            tonic::Code::PermissionDenied => Self::PermissionDenied,
            tonic::Code::Unauthenticated => Self::Unauthenticated,
            tonic::Code::DeadlineExceeded => Self::DeadlineExceeded,
            tonic::Code::NotFound => Self::NotFound,
            tonic::Code::AlreadyExists => Self::Conflict,
            tonic::Code::ResourceExhausted => Self::Capacity,
            tonic::Code::Unavailable | tonic::Code::Cancelled | tonic::Code::Aborted => {
                Self::Unavailable
            }
            tonic::Code::Unimplemented => Self::Unsupported,
            _ => Self::Internal,
        }
    }
}

/// In-band root recovery/group/source-bootstrap unavailable reason.
pub fn root_recovery_unavailable(failure: ReadFailure) -> wire::RootRecoveryUnavailable {
    root_recovery_reason(match failure {
        ReadFailure::NoQuorum => wire::RootRecoveryUnavailableReason::NoQuorum,
        ReadFailure::StaleRoute => wire::RootRecoveryUnavailableReason::StaleRoute,
        ReadFailure::PermissionDenied => wire::RootRecoveryUnavailableReason::PermissionDenied,
        ReadFailure::DeadlineExceeded => wire::RootRecoveryUnavailableReason::Deadline,
        ReadFailure::Unavailable => wire::RootRecoveryUnavailableReason::Unavailable,
    })
}

pub fn root_recovery_reason(
    reason: wire::RootRecoveryUnavailableReason,
) -> wire::RootRecoveryUnavailable {
    wire::RootRecoveryUnavailable {
        reason: reason as i32,
    }
}

/// Root actor rejection uses the same wire enum as root recovery unavailable.
/// The existing ClockRegression -> Unavailable wire value is preserved.
pub fn root_actor_rejection(reason: RootActorRejection) -> wire::RootRecoveryUnavailable {
    root_recovery_reason(match reason {
        RootActorRejection::PermissionDenied => {
            wire::RootRecoveryUnavailableReason::PermissionDenied
        }
        RootActorRejection::StaleRoute => wire::RootRecoveryUnavailableReason::StaleRoute,
        RootActorRejection::ClockRegression => wire::RootRecoveryUnavailableReason::Unavailable,
        RootActorRejection::Conflict => wire::RootRecoveryUnavailableReason::Conflict,
        RootActorRejection::Capacity => wire::RootRecoveryUnavailableReason::Capacity,
    })
}

pub fn source_authority_unavailable(failure: ReadFailure) -> wire::SourceAuthorityUnavailable {
    source_authority_reason(match failure {
        ReadFailure::NoQuorum => wire::source_authority_unavailable::Reason::NoQuorum,
        ReadFailure::StaleRoute => wire::source_authority_unavailable::Reason::StaleRoute,
        ReadFailure::PermissionDenied => {
            wire::source_authority_unavailable::Reason::PermissionDenied
        }
        ReadFailure::DeadlineExceeded => wire::source_authority_unavailable::Reason::Deadline,
        ReadFailure::Unavailable => wire::source_authority_unavailable::Reason::Unavailable,
    })
}

pub fn source_authority_reason(
    reason: wire::source_authority_unavailable::Reason,
) -> wire::SourceAuthorityUnavailable {
    wire::SourceAuthorityUnavailable {
        reason: reason as i32,
    }
}

pub fn source_authority_rejection(
    rejection: SourceAuthorityRejection,
) -> wire::SourceAuthorityUnavailable {
    use wire::source_authority_unavailable::Reason;
    source_authority_reason(match rejection {
        SourceAuthorityRejection::StaleRoute => Reason::StaleRoute,
        SourceAuthorityRejection::PermissionDenied => Reason::PermissionDenied,
        SourceAuthorityRejection::Conflict => Reason::Conflict,
        SourceAuthorityRejection::StalePublicationEpoch => Reason::StalePublicationEpoch,
        SourceAuthorityRejection::Capacity => Reason::Capacity,
        SourceAuthorityRejection::SqlSessionActiveQuota => Reason::SqlSessionActiveQuota,
        SourceAuthorityRejection::Unsupported => Reason::Unsupported,
        SourceAuthorityRejection::ClockRegression => Reason::ClockRegression,
    })
}

pub fn task_window_unavailable(failure: ReadFailure) -> wire::TaskWindowUnavailable {
    task_window_reason(match failure {
        ReadFailure::NoQuorum => wire::task_window_unavailable::Reason::NoQuorum,
        ReadFailure::StaleRoute => wire::task_window_unavailable::Reason::StaleRoute,
        ReadFailure::PermissionDenied => wire::task_window_unavailable::Reason::PermissionDenied,
        ReadFailure::DeadlineExceeded => wire::task_window_unavailable::Reason::Deadline,
        ReadFailure::Unavailable => wire::task_window_unavailable::Reason::Unavailable,
    })
}

pub fn task_window_reason(
    reason: wire::task_window_unavailable::Reason,
) -> wire::TaskWindowUnavailable {
    wire::TaskWindowUnavailable {
        reason: reason as i32,
    }
}

pub fn task_window_rejection(rejection: TaskWindowRejection) -> wire::TaskWindowUnavailable {
    use wire::task_window_unavailable::Reason;
    task_window_reason(match rejection {
        TaskWindowRejection::PermissionDenied => Reason::PermissionDenied,
        TaskWindowRejection::StaleRoute => Reason::StaleRoute,
        TaskWindowRejection::StaleOwnerFence => Reason::StaleOwnerFence,
        TaskWindowRejection::StaleScopeFence => Reason::StaleScopeFence,
        TaskWindowRejection::ClockRegression => Reason::ClockRegression,
        TaskWindowRejection::Conflict => Reason::Conflict,
        TaskWindowRejection::Capacity => Reason::Capacity,
        TaskWindowRejection::DrainUnproven => Reason::DrainUnproven,
        TaskWindowRejection::UnknownOutcome => Reason::UnknownOutcome,
        TaskWindowRejection::WindowClosed => Reason::WindowClosed,
        TaskWindowRejection::Expired => Reason::Expired,
        TaskWindowRejection::ArchiveUnavailable => Reason::Unavailable,
        TaskWindowRejection::StaleAttempt => Reason::StaleAttempt,
    })
}

/// Typed read-failure to gRPC status mapping used by reverse provider paths.
/// Messages are fixed local text and never include peer/server detail.
pub fn backup_authority_status(failure: ReadFailure) -> Status {
    match failure {
        ReadFailure::PermissionDenied => {
            Status::permission_denied("current original root backup authority denied")
        }
        ReadFailure::DeadlineExceeded => {
            Status::deadline_exceeded("original backup authority deadline")
        }
        ReadFailure::NoQuorum | ReadFailure::StaleRoute | ReadFailure::Unavailable => {
            Status::unavailable(
                "original root backup authority unavailable or admission outcome unknown",
            )
        }
    }
}

/// Peer RPC io error mapping. Permission and malformed-frame classes are
/// preserved; timeouts become `deadline_exceeded`; everything else unavailable.
pub fn peer_error(error: io::Error) -> Status {
    match ErrorClass::from_io_kind(error.kind()) {
        ErrorClass::PermissionDenied => Status::permission_denied("peer authority denied"),
        ErrorClass::Unauthenticated => Status::unauthenticated("peer authentication denied"),
        ErrorClass::InvalidArgument => Status::invalid_argument("invalid peer frame"),
        ErrorClass::DeadlineExceeded => Status::deadline_exceeded("peer operation deadline"),
        _ => Status::unavailable("peer operation unavailable"),
    }
}

/// Remote directory RPC status classification. Explicit authentication and
/// authorization denial stay terminal; infrastructure failures stay
/// unavailable/deadline; protocol/internal failures retain their own class
/// rather than becoming a fabricated permission denial.
pub fn remote_directory_rpc_failure(status: &Status) -> io::Error {
    match ErrorClass::from_status(status) {
        ErrorClass::PermissionDenied | ErrorClass::Unauthenticated => io::Error::new(
            ErrorKind::PermissionDenied,
            "exact current remote root placement authority denied",
        ),
        ErrorClass::DeadlineExceeded => io::Error::new(
            ErrorKind::TimedOut,
            "fresh current remote root placement deadline exceeded",
        ),
        ErrorClass::Unavailable | ErrorClass::Capacity => {
            io::Error::other("fresh current remote root placement unavailable")
        }
        ErrorClass::InvalidArgument => io::Error::new(
            ErrorKind::InvalidData,
            "fresh current remote root placement protocol rejected",
        ),
        ErrorClass::Unsupported => io::Error::new(
            ErrorKind::Unsupported,
            "fresh current remote root placement unsupported",
        ),
        _ => io::Error::other("fresh current remote root placement internal failure"),
    }
}

/// Read-only provider RPC status mapping. Authentication/authorization,
/// deadlines, protocol rejection and availability keep their distinct classes.
/// All messages are fixed local text and never include remote provider detail.
pub fn provider_rpc_failure(status: &Status) -> io::Error {
    match ErrorClass::from_status(status) {
        ErrorClass::PermissionDenied => io::Error::new(
            ErrorKind::PermissionDenied,
            "original provider authority denied",
        ),
        ErrorClass::Unauthenticated => io::Error::new(
            ErrorKind::PermissionDenied,
            "original provider authentication denied",
        ),
        ErrorClass::DeadlineExceeded => io::Error::new(
            ErrorKind::TimedOut,
            "original provider RPC deadline exceeded",
        ),
        ErrorClass::Unavailable | ErrorClass::Capacity => {
            io::Error::other("original provider unavailable")
        }
        ErrorClass::InvalidArgument => io::Error::new(
            ErrorKind::InvalidData,
            "original provider protocol rejected",
        ),
        ErrorClass::Unsupported => io::Error::new(
            ErrorKind::Unsupported,
            "original provider capability unsupported",
        ),
        _ => provider_error(ErrorKind::Other),
    }
}

/// Read-only provider RPC timeout classification.
pub fn provider_timeout() -> io::Error {
    io::Error::new(
        ErrorKind::TimedOut,
        "original provider RPC deadline exceeded",
    )
}

/// Provider transport failures fold into one secret-free classification: a
/// failed or timed-out call may already have reached the provider, so callers
/// must resolve the original operation instead of treating it as rejected.
pub fn provider_error(kind: ErrorKind) -> io::Error {
    match ErrorClass::from_io_kind(kind) {
        ErrorClass::DeadlineExceeded => io::Error::new(
            ErrorKind::TimedOut,
            "original provider transport rejected or outcome unknown",
        ),
        ErrorClass::PermissionDenied | ErrorClass::Unauthenticated => io::Error::new(
            ErrorKind::PermissionDenied,
            "original provider transport rejected or outcome unknown",
        ),
        _ => io::Error::other("original provider transport rejected or outcome unknown"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_reason_values_preserve_the_wire_numbers() {
        assert_eq!(
            source_authority_rejection(SourceAuthorityRejection::Capacity).reason,
            4
        );
        let quota = SourceAuthorityRejection::read_tag(8).unwrap();
        assert_eq!(quota, SourceAuthorityRejection::SqlSessionActiveQuota);
        assert_eq!(source_authority_rejection(quota).reason, 12);
        assert_eq!(
            source_authority_rejection(SourceAuthorityRejection::Unsupported).reason,
            wire::source_authority_unavailable::Reason::Unsupported as i32
        );
        assert_eq!(root_recovery_unavailable(ReadFailure::NoQuorum).reason, 1);
        assert_eq!(
            root_recovery_unavailable(ReadFailure::DeadlineExceeded).reason,
            4
        );
        assert_eq!(
            root_recovery_unavailable(ReadFailure::Unavailable).reason,
            8
        );
        assert_eq!(
            root_actor_rejection(RootActorRejection::ClockRegression).reason,
            8
        );
        assert_eq!(
            source_authority_unavailable(ReadFailure::NoQuorum).reason,
            7
        );
        assert_eq!(
            source_authority_unavailable(ReadFailure::Unavailable).reason,
            10
        );
        assert_eq!(
            task_window_unavailable(ReadFailure::DeadlineExceeded).reason,
            13
        );
        assert_eq!(
            task_window_rejection(TaskWindowRejection::DrainUnproven).reason,
            8
        );
    }

    #[test]
    fn status_and_io_classes_unify_timeout_and_invalid_data() {
        assert_eq!(
            ErrorClass::from_io_kind(ErrorKind::TimedOut),
            ErrorClass::DeadlineExceeded
        );
        assert_eq!(
            ErrorClass::from_status(&Status::deadline_exceeded("x")),
            ErrorClass::DeadlineExceeded
        );
        assert_eq!(
            ErrorClass::from_io_kind(ErrorKind::InvalidData),
            ErrorClass::InvalidArgument
        );
        assert_eq!(
            ErrorClass::from_status(&Status::invalid_argument("x")),
            ErrorClass::InvalidArgument
        );
        assert_eq!(
            ErrorClass::from_status(&Status::permission_denied("x")),
            ErrorClass::PermissionDenied
        );
        assert_eq!(
            ErrorClass::from_status(&Status::unauthenticated("x")),
            ErrorClass::Unauthenticated
        );
        assert_eq!(
            ErrorClass::from_status(&Status::unavailable("x")),
            ErrorClass::Unavailable
        );
        assert_eq!(
            peer_error(io::Error::new(ErrorKind::TimedOut, "x")).code(),
            tonic::Code::DeadlineExceeded
        );
        assert_eq!(
            peer_error(io::Error::new(ErrorKind::InvalidData, "x")).code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            peer_error(io::Error::new(ErrorKind::PermissionDenied, "x")).code(),
            tonic::Code::PermissionDenied
        );
        let denied = remote_directory_rpc_failure(&Status::permission_denied("server secret"));
        assert_eq!(denied.kind(), ErrorKind::PermissionDenied);
        assert!(!denied.to_string().contains("server secret"));
        let internal = remote_directory_rpc_failure(&Status::internal("server secret"));
        assert_ne!(internal.kind(), ErrorKind::PermissionDenied);
        assert!(!internal.to_string().contains("server secret"));
        let provider_denied = provider_rpc_failure(&Status::permission_denied("secret"));
        assert_eq!(provider_denied.kind(), ErrorKind::PermissionDenied);
        let provider_deadline = provider_rpc_failure(&Status::deadline_exceeded("secret"));
        assert_eq!(provider_deadline.kind(), ErrorKind::TimedOut);
        let provider_invalid = provider_rpc_failure(&Status::invalid_argument("secret"));
        assert_eq!(provider_invalid.kind(), ErrorKind::InvalidData);
        let provider_unavailable = provider_rpc_failure(&Status::unavailable("secret"));
        assert_eq!(provider_unavailable.kind(), ErrorKind::Other);
        for error in [
            provider_denied,
            provider_deadline,
            provider_invalid,
            provider_unavailable,
        ] {
            assert!(!error.to_string().contains("secret"));
        }
    }
}
