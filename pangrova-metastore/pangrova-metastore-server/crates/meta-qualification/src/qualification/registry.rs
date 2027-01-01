//! Real production `user_listener` qualification of the generated
//! WorkerRegistryService and CoordinatorMembershipService RPC paths over the
//! same signed three-phase root, pinned mTLS and real MetaStateMachine.
//! A test-only MetaBackupProviderService peer speaks the production reverse
//! authority protocol (Preview/Admit/Verify/Read); no registry or membership
//! service is replaced or bypassed.
use super::{
    coordinator::{
        baseline_from_wire, coord_mark_ready, coord_mutate, coord_receipt, coord_register,
        coord_rejected, coord_renew, coord_request, fence_from_wire, wire_fence, CoordClient,
    },
    hex, mtls_channel, private,
    recovery::RecoveryControl,
    reserve_addrs, run_qualification, shift,
    source::{catalog_intent_digest, frame_u16, wire_source_policy},
    window::{
        live_attempt_id, live_complete_action, live_dispatch_action, live_open_action,
        live_owner_fence, live_request, live_reserve_action, live_window_manifest,
        live_window_mutate, live_window_read, live_window_request, wire_interval, TaskWindowClient,
    },
    wire::{
        from_wire_log, from_wire_route, from_wire_time, wire_log, wire_route, wire_time,
        ExecutionClient,
    },
    worker::{
        member_fence, wire_worker_fence, worker_member, worker_mutate, worker_registration,
        worker_rejected, WorkerClient,
    },
    AdvancingClock, Fixture,
};
use crate::pki::{self, issue_cert as cert, sign_ed25519, signer_key};
use meta_protocol::{
    command::InstantValue,
    coordinator::{
        CoordinatorFence, CoordinatorIdentity, CoordinatorMembershipAction,
        CoordinatorMembershipIntent, CoordinatorRegistration, COORDINATOR_REGISTRY_SCOPE,
    },
    execution::owner::{ExecutionAction, ExecutionOwnerIntent},
    journal::command::{QueryJournalCommand, QueryJournalIntent},
    journal::provider::QueryJournalProviderPolicy,
    object::{ImmutableObjectRef, ObjectProvider},
    receipt::archive::transfer::ArchiveNamespace,
    root::bootstrap::{RootBootstrapManifest, VerifiedRootBootstrap},
    root::directory::{
        DirectoryBudget, GroupDescriptor, ReplicaNode, RootActorEnrollment, RootActorRole,
        ROOT_DIRECTORY_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    root::genesis::{RootGenesisBody, RootGenesisCommand},
    root::scope::{RegistryProvisionPolicy, RootScopeSpec, ScopeRecoveryPending},
    rpc as wire,
    source::acl::{
        AclCell, DirectRoleAssignments, GrantChildren, OriginalGrant, RoleGrants, TenantAuthority,
        TenantMembership,
    },
    source::bootstrap::import::{
        SourceBootstrapAction, SourceBootstrapCell, SourceBootstrapImportPage,
    },
    source::bootstrap::receipt::SourceBootstrapEvidence,
    source::input::FrameProviderPolicy,
    source::policy::{
        CatalogConfigProviderPolicy, InitialSourceAuthority, InitialSourceRoster, SourceScopePolicy,
    },
    source::qualification::{InstallCatalogConfigQualification, SignedOriginalReleaseRole},
    source::session::{SqlSessionCell, SqlTenantRoster},
    state::{GroupPlacementIdentity, ReceiptBudget},
    storage::PersistedLogId,
    task::window::{
        TaskWindowAction, TaskWindowDrainState, TaskWindowIdentity, TaskWindowIntent,
        TaskWindowOutcome, TaskWindowScopeFence, TaskWindowSinkContract,
    },
    worker::{RegisterMode, WorkerAction, WorkerFence, WorkerIdentity, WORKER_REGISTRY_SCOPE},
};
use meta_raft::replica::{ReadDeadline, TrustedReadClock};
use meta_server::{
    authority::LocalRootAuthority,
    clock::SystemReadClock,
    config::OperatorConfig,
    runtime::{self, RootStart},
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{atomic::Ordering, Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{
    transport::{
        Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig,
    },
    Code, Request, Response, Status,
};

mod config;
mod embedding;
mod iceberg;
mod membership;
mod metadata;
mod provider;
mod publication;
mod recovery;

use config::*;
use provider::*;
use publication::*;
use recovery::*;

const CLUSTER: &[u8] = b"registry-membership-qualification";
const GROUP: &[u8] = b"root";
const FEATURES: u64 = 1 | 2 | 4 | 8 | 32 | 64 | 128 | 256 | 512 | 1024 | 2048;
const DOMAIN: &str = "00000000-0000-0000-0000-000000000001";
