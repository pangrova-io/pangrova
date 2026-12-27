//! Real production remote-only nonroot host and pending target activation
//! qualification. Starts a real signed root, releases root retention through
//! the production provider reverse protocol, provisions one pending group,
//! boots the real target Raft owner over pinned mTLS, activates it through
//! the production all-voter collector, then proves active remote serve and
//! negative denied paths.
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    group::provision::{
        GroupBootstrapBody, GroupBootstrapManifest, RootGroupAction, RootGroupIntent,
        SignedGroupBootstrap,
    },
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
    storage::{MembershipLimits, PersistedLogId, PersistedMembership, PersistedStoredMembership},
};
use meta_raft::replica::{ReadDeadline, TrustedReadClock};
use meta_server::{
    authority::LocalRootAuthority,
    config::OperatorConfig,
    runtime::{self, RootStart, TargetStart},
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicI64, Ordering},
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
    hex, mtls_channel, pem_leaf, private, private_file, reserve_addrs, run_qualification, shift,
    storage_limits,
    wire::{from_wire_log, from_wire_time, wire_log, wire_route, wire_time},
    AdvancingClock, Fixture,
};
use crate::pki;
mod placement;
mod support;
use support::*;

static NEXT_QUALIFICATION_PATH: AtomicI64 = AtomicI64::new(0);
const CLUSTER: &[u8] = b"remote-host-qualification";
const ROOT_GROUP: &[u8] = b"root";
const TARGET_GROUP: &[u8] = b"data";
const FEATURES: u64 = 201;

#[test]
fn actual_remote_host_startup_pending_activation_and_denials() {
    run_qualification("meta-remote-host-qualification-1v", || {
        actual_remote_host_scenario_inner(1)
    });
}

#[test]
fn actual_three_voter_pending_target_activation_restart_and_denials() {
    run_qualification("meta-remote-host-qualification-3v", || {
        actual_remote_host_scenario_inner(3)
    });
}
async fn actual_remote_host_scenario_inner(voter_count: usize) {
    include!("remote/pending_scenario.rs");
}
