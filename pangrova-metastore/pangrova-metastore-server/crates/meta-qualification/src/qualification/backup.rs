//! Real production root backup-provider qualification. Starts real signed
//! root runtimes over pinned mTLS, drives the actual reverse backup-authority
//! Admit/PUT/Verify/Read protocol from a pinned provider role, interrupts the
//! capture after durable provider ACK, restarts or fails over the root through
//! ordinary `serve` authority, proves exact resume without a repeated PUT,
//! verifies Completed-state restart before retention release, and qualifies
//! 3-voter quorum bootstrap, leader failover, release idempotence and
//! insufficient-quorum denial.
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    object::ObjectProvider,
    receipt::archive::transfer::ArchiveNamespace,
    root::bootstrap::{RootBootstrapManifest, VerifiedRootBootstrap},
    root::directory::{
        DirectoryBudget, GroupDescriptor, ReplicaNode, RootActorEnrollment, RootActorRole,
        ROOT_DIRECTORY_SCOPE,
    },
    root::genesis::{RootGenesisBody, RootGenesisCommand},
    rpc as wire,
    state::{GroupPlacementIdentity, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_raft::{
    node::RunningGroup,
    replica::{ReadDeadline, RootBackupRecoveryStatus, TrustedReadClock},
};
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
        atomic::{AtomicBool, AtomicUsize, Ordering},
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
    hex, mtls_channel, pem_leaf, private,
    recovery::{issue_root_role, mutate_root, RecoveryControl},
    reserve_addrs, run_qualification, shift, storage_limits,
    wire::{from_wire_time, wire_deadline, wire_log, wire_route, wire_time},
    AdvancingClock, Fixture,
};
use crate::pki;
mod authority;
mod budget;
mod config;
mod failover;
mod genesis;
mod provider;
mod recovery;
mod status;
mod wait;

use authority::*;
use config::*;
use genesis::*;
use provider::*;
use wait::*;

const CLUSTER: &[u8] = b"root-backup-recovery-qualification";
const ROOT_GROUP: &[u8] = b"root";
const FEATURES: u64 = 201;
