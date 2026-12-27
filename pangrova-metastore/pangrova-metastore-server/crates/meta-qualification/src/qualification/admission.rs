//! Real multi-voter production scope-budget and runtime-admission
//! qualification. Runs the actual signed root and production mTLS user
//! listeners on three independent stores/certificates/process incarnations
//! (in-process hosts; each host owns a distinct RocksDB directory and real
//! production transport), then exercises scope budget creation, immutable
//! replay/conflict, concurrent TaskWindow reservations with out-of-quota
//! rejection, execution-anchor quota, cross-scope isolation, stale
//! fence/authorization denial, bounded/impossible request rejection, leader
//! failover with quorum and linear reads, minority denial and full restart
//! durability of accounting and reservations.
//! The environment is a single host with three real production runtime
//! instances (distinct stores and TLS leaves, not OS processes).
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    coordinator::{CoordinatorIdentity, CoordinatorRegistration, COORDINATOR_REGISTRY_SCOPE},
    execution::owner::{ExecutionAction, ExecutionOwnerIntent},
    journal::command::{QueryJournalCommand, QueryJournalIntent},
    journal::provider::QueryJournalProviderPolicy,
    object::{ImmutableObjectRef, ObjectProvider},
    receipt::archive::transfer::ArchiveNamespace,
    root::bootstrap::{RootBootstrapManifest, VerifiedRootBootstrap},
    root::directory::{
        DirectoryBudget, GroupDescriptor, ReplicaNode, RootActorEnrollment, RootActorRole,
        EXECUTION_OWNER_SCOPE, ROOT_DIRECTORY_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    root::genesis::{RootGenesisBody, RootGenesisCommand},
    root::scope::{RegistryProvisionPolicy, RootScopeSpec, ScopeRecoveryPending},
    rpc as wire,
    source::acl::{AclCell, TenantAuthority},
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
    worker::{RegisterMode, WorkerAction, WorkerIdentity, WORKER_REGISTRY_SCOPE},
};
use meta_raft::replica::{ReadDeadline, TrustedReadClock};
use meta_server::{
    authority::LocalRootAuthority,
    config::OperatorConfig,
    runtime::{self, RootStart},
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{
    transport::{
        Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig,
    },
    Request, Response, Status,
};

use super::{
    coordinator::{
        baseline_from_wire, coord_mark_ready, coord_mutate, coord_receipt, coord_register,
        coord_rejected, coord_renew, coord_request, fence_from_wire, wire_fence, CoordClient,
    },
    hex, mtls_channel, private,
    recovery::{issue_root_role, mutate_root, RecoveryControl},
    reserve_addrs, run_qualification, shift,
    source::{catalog_intent_digest, frame_u16, wire_source_policy},
    storage_limits,
    window::{
        live_attempt_id, live_complete_action, live_dispatch_action, live_open_action,
        live_owner_fence, live_request, live_reserve_action, live_window_manifest,
        live_window_mutate, live_window_read, live_window_request_with_digest, wire_interval,
        TaskWindowClient,
    },
    wire::{
        from_wire_log, from_wire_route, from_wire_time, wire_deadline, wire_log, wire_route,
        wire_time, ExecutionClient,
    },
    worker::{
        member_fence, worker_member, worker_mutate, worker_registration, worker_rejected,
        WorkerClient,
    },
    AdvancingClock, Fixture,
};
use crate::pki;

mod config;
mod genesis;
mod limits;
mod live;
mod peer_recovery;
mod provider;
mod recovery;

use config::*;
use genesis::*;
use live::*;
use provider::*;
use recovery::*;

const CLUSTER: &[u8] = b"budget-admission-qualification";
const ROOT_GROUP: &[u8] = b"root";
const FEATURES: u64 = 1 | 2 | 4 | 8 | 32 | 64 | 128 | 256 | 512 | 1024 | 2048;
const DOMAIN: &str = "11111111-1111-1111-1111-111111111111";
